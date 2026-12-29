// What `pgfork move` runs inside a VM, as root. It is built into pgfork, and removes its own file as it starts.
//
// It starts on the live database, together with a psql, and both are part of the snapshot: in the copy they run already,
// where starting a program would take longer than all the rest. Each connection to PORT brings $TOKEN and an order:
//
//   sql                      This connection is the psql's from now on. Once it is closed, everything here ends.
//   look SERVER PID...       Says of running Postgres sessions what no view shows. SERVER is the psql's server process:
//                            clients will wait for what it does, so from now on it goes before all others.
//   join PID STAMP SERVER    In the copy: builds the far end of the session's client connection again, says how many bytes
//                            had arrived in each direction, waits for a G, and then passes bytes.
//
// Postgres is process 1 in the VM, so an orphan would become its child, and one that is killed would look like a crash to
// it. That is why nothing is ever killed here, and why this program ends last.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dirent.h>
#include <elf.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <linux/fib_rules.h>
#include <linux/rtnetlink.h>
#include <linux/sockios.h>
#include <linux/tcp.h>
#include <netinet/in.h>
#include <poll.h>
#include <setjmp.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

enum { PORT = 6000, POSTGRES = 5432, LONGEST = 1 << 20 };

// A failure ends the work on one session, not on the others.
static jmp_buf next;
static char why[256];

static void fail(const char *what) {
  snprintf(why, sizeof why, "%s: %s", what, strerror(errno));
  longjmp(next, 1);
}

static long must(long result, const char *what) {
  if (result < 0) fail(what);
  return result;
}

static FILE *proc(int pid, const char *file) {
  char path[64];
  snprintf(path, sizeof path, "/proc/%d/%s", pid, file);
  FILE *f = fopen(path, "r");
  if (!f) fail(path);
  return f;
}

// Calls `each` with every connected socket of a process, until it answers yes. What it gets is a duplicate.
static int sockets(int pid, int (*each)(int fd)) {
  char path[64];
  snprintf(path, sizeof path, "/proc/%d/fd", pid);
  int process = must(syscall(SYS_pidfd_open, pid, 0), "pidfd_open");
  DIR *dir = opendir(path);
  if (!dir) fail(path);
  int yes = 0;
  for (struct dirent *entry; !yes && (entry = readdir(dir));) {
    if (entry->d_name[0] == '.') continue;
    int fd = syscall(SYS_pidfd_getfd, process, atoi(entry->d_name), 0);
    if (fd < 0 && errno == EBADF) continue;
    must(fd, "pidfd_getfd");
    struct sockaddr_storage peer;
    socklen_t size = sizeof peer;
    yes = !getpeername(fd, (void *)&peer, &size) && each(fd);
    if (!yes) close(fd);
  }
  closedir(dir);
  close(process);
  return yes;
}

// ---- look

static char *program;
static uint64_t base;
static int memory = -1;

// Where an exported variable of the running postgres is.
static uint64_t symbol(const char *name) {
  Elf64_Ehdr *head = (void *)program;
  Elf64_Shdr *sections = (void *)(program + head->e_shoff);
  for (int i = 0; i < head->e_shnum; i++) {
    if (sections[i].sh_type != SHT_DYNSYM) continue;
    Elf64_Sym *symbols = (void *)(program + sections[i].sh_offset);
    char *names = program + sections[sections[i].sh_link].sh_offset;
    for (uint64_t k = 0; k < sections[i].sh_size / sizeof *symbols; k++) {
      if (symbols[k].st_shndx && !strcmp(names + symbols[k].st_name, name)) return base + symbols[k].st_value;
    }
  }
  errno = ENOENT;
  fail(name);
  return 0;
}

static uint64_t get(uint64_t at, int size) {
  uint64_t value = 0;
  return pread(memory, &value, size, at) == size ? value : 0;
}

// The value of an exported variable.
static int variable(const char *name, int size) {
  int value = 0;
  if (pread(memory, &value, size, symbol(name)) != size) fail(name);
  return value;
}

// The text at an address, or an empty one if it is too long to compare.
static const char *text(uint64_t at, char *into) {
  for (size_t have = 0; at && have <= LONGEST - 4096;) {
    ssize_t got = pread(memory, into + have, 4096 - (at + have) % 4096, at + have);
    if (got <= 0) break;
    if (memchr(into + have, 0, got)) return into;
    have += got;
  }
  return "";
}

static int connections;
static int count(int fd) {
  (void)fd;
  connections++;
  return 0;
}

static size_t inspect(int pid) {
  char path[64], line[512];
  struct stat file;
  snprintf(path, sizeof path, "/proc/%d/exe", pid);
  int exe = must(open(path, O_RDONLY | O_CLOEXEC), path);
  must(fstat(exe, &file), path);
  program = mmap(0, file.st_size, PROT_READ, MAP_PRIVATE, exe, 0);
  close(exe);
  if (program == MAP_FAILED) fail("mmap");
  FILE *maps = proc(pid, "maps");
  unsigned long long inode = 0, from = 0, offset = 1;
  while (fgets(line, sizeof line, maps)) {
    if (sscanf(line, "%llx-%*x %*s %llx %*s %llu", &from, &offset, &inode) == 3 && inode == file.st_ino && !offset) break;
  }
  fclose(maps);
  base = ((Elf64_Ehdr *)program)->e_type == ET_EXEC ? 0 : from;
  snprintf(path, sizeof path, "/proc/%d/mem", pid);
  if (memory >= 0) close(memory);
  memory = must(open(path, O_RDONLY | O_CLOEXEC), path);
  if (variable("MyProcPid", 4) != pid) {
    errno = EFAULT;
    fail("MyProcPid");
  }
  return file.st_size;
}

static void inspected(size_t size) {
  munmap(program, size);
  close(memory);
  memory = -1;
}

// Only our own psql runs these probes. It is part of the snapshot, so both helpers use the same layout.
enum { SELECT_PORTAL = 0, MULTI_PORTAL = 4, ACTIVE = 3 };
static int source_offset, status_offset;

static void invalid(const char *what) {
  errno = EPROTO;
  fail(what);
}

// psql's expected cancellation error precedes its marker. Consume both before issuing another command.
static int marker(int out) {
  char line[512];
  struct pollfd fd = {out, POLLIN, 0};
  for (int i = 0; i < 8; i++) {
    int value;
    size_t n = 0;
    do {
      if (n == sizeof line - 1 || poll(&fd, 1, 10000) != 1 || read(out, line + n, 1) != 1)
        invalid("portal calibration: psql did not answer");
    } while (line[n++] != '\n');
    line[n] = 0;
    if (sscanf(line, "pgfork:%d", &value) == 1) return value;
  }
  invalid("portal calibration: missing psql marker");
  return 0;
}

struct sample {
  uint32_t fields[64];
  uint32_t sources;
};

static struct sample probe(int in, int out, int pid, int select_query) {
  char sql[192], check[sizeof sql];
  unsigned long long nonce;
  if (getrandom(&nonce, sizeof nonce, 0) != sizeof nonce) fail("portal calibration: random marker");
  // The server may be descheduled under load. Cancel as soon as the marked query is visible.
  snprintf(sql, sizeof sql, select_query ? "SELECT /* pgfork_%llx */ pg_sleep(10);"
                                        : "DO /* pgfork_%llx */ $$ BEGIN PERFORM pg_sleep(10); END $$;", nonce);
  size_t length = strlen(sql) + 1;
  uint64_t active = symbol("ActivePortal"), words = symbol("debug_query_string");
  struct sample sample = {0};
  must(dprintf(in, "%s\n\\echo pgfork::SQLSTATE\n", sql), "sending the calibration query");
  for (int tries = 0; tries < 5000 && !sample.sources; tries++) {
    usleep(1000);
    uint64_t portal = get(active, 8), query = get(words, 8);
    if (!portal || !query || pread(memory, check, length, query) != (ssize_t)length || memcmp(check, sql, length))
      continue;
    if (pread(memory, sample.fields, sizeof sample.fields, portal) != sizeof sample.fields) continue;
    for (int i = 0; i < 32; i++) {
      uint64_t address;
      memcpy(&address, sample.fields + 2 * i, sizeof address);
      if (address && pread(memory, check, length, address) == (ssize_t)length && !memcmp(check, sql, length))
        sample.sources |= 1u << i;
    }
  }
  if (!sample.sources)
    invalid(select_query ? "portal calibration: missing SELECT text" : "portal calibration: missing DO text");
  must(kill(pid, SIGINT), "cancelling the calibration query");
  if (marker(out) != 57014) invalid("portal calibration: query did not cancel");
  return sample;
}

static void calibrate(int in, int out) {
  must(dprintf(in, "SET search_path = pg_catalog; SELECT 'pgfork:' || pg_backend_pid();\n"
                   "\\set ON_ERROR_STOP off\n"), "starting portal calibration");
  int pid = marker(out);
  if (pid <= 1) invalid("portal calibration: invalid backend PID");
  size_t size = inspect(pid);
  // ActivePortal can point to a portal that is still starting. Retry only an empty match, never an ambiguous one.
  int matches = 0;
  for (int tries = 0; tries < 10 && !matches; tries++) {
    struct sample first = probe(in, out, pid, 1);
    struct sample second = probe(in, out, pid, 0);
    if (__builtin_popcount(first.sources) != 1 || __builtin_popcount(second.sources) != 1)
      invalid("portal calibration: ambiguous sourceText");
    if (first.sources != second.sources) invalid("portal calibration: sourceText moved between probes");
    source_offset = __builtin_ctz(first.sources) * 8;
    // Both layouts have cursorOptions after strategy. Older servers also have a padded run_once.
    for (int i = 0; i + 2 < 64; i++) {
      if (first.fields[i] != SELECT_PORTAL || second.fields[i] != MULTI_PORTAL) continue;
      for (int j = i + 2; j <= i + 3 && j < 64; j++) {
        if (first.fields[j] == ACTIVE && second.fields[j] == ACTIVE) {
          status_offset = j * 4;
          matches++;
        }
      }
    }
  }
  inspected(size);
  must(dprintf(in, "\\set ON_ERROR_STOP on\n"), "ending portal calibration");
  if (!matches) invalid("portal calibration: no active status matched both probes");
  if (matches > 1) invalid("portal calibration: ambiguous active status");
}

static void look(int pid) {
  static char said[LONGEST], own[LONGEST];
  size_t size = inspect(pid);
  // While a function runs a cursor of its own, that one is the active portal, so look for a while.
  uint64_t active = symbol("ActivePortal"), words = symbol("debug_query_string");
  int running = 0;
  for (int tries = 0; tries < 50 && !running; tries++) {
    if (tries) usleep(1000);
    uint64_t portal = get(active, 8);
    if (!portal && tries) break;
    const char *asked = text(get(words, 8), said);
    if (asked != said) said[0] = 0;
    running = portal && *asked && get(portal + status_offset, 4) == ACTIVE &&
              !strcmp(asked, text(get(portal + source_offset, 8), own));
  }
  connections = 0;
  sockets(pid, count);
  int level = variable("XactIsoLevel", 4), reads = variable("XactReadOnly", 1), sees = variable("FirstSnapshotSet", 1);
  int kinds = variable("restrict_nonsystem_relation_kind", 4), patience = variable("IdleSessionTimeout", 4);
  printf("%d %d %d %d %d %d %d %d x", pid, running, level, reads, sees, connections, kinds, patience);
  for (char *c = said; *c; c++) printf("%02x", (unsigned char)*c);
  puts("");
  inspected(size);
}

// ---- join

struct ask {
  struct nlmsghdr head;
  char body[256];
};

static void put(struct ask *ask, int type, const void *data, int size) {
  struct rtattr *attribute = (void *)((char *)ask + NLMSG_ALIGN(ask->head.nlmsg_len));
  attribute->rta_type = type;
  attribute->rta_len = RTA_LENGTH(size);
  memcpy(RTA_DATA(attribute), data, size);
  ask->head.nlmsg_len = NLMSG_ALIGN(ask->head.nlmsg_len) + RTA_ALIGN(attribute->rta_len);
}

static void tell(struct ask *ask, const char *what) {
  char answer[4096];
  int s = must(socket(AF_NETLINK, SOCK_RAW | SOCK_CLOEXEC, NETLINK_ROUTE), what);
  must(send(s, ask, ask->head.nlmsg_len, 0), what);
  must(recv(s, answer, sizeof answer, 0), what);
  close(s);
  struct nlmsgerr *error = NLMSG_DATA((struct nlmsghdr *)answer);
  // It is there already, from the session before.
  if (error->error && error->error != -EEXIST) {
    errno = -error->error;
    fail(what);
  }
}

// The copy has a new address. This gives it the old one too, and sends what goes from there to the old client's address
// to the VM itself.
static void route_home(uint32_t old, uint32_t client) {
  const int flags = NLM_F_REQUEST | NLM_F_ACK | NLM_F_CREATE | NLM_F_EXCL;
  uint32_t table = 77, first = 1, lo = 1;
  struct ask address = {{NLMSG_LENGTH(sizeof(struct ifaddrmsg)), RTM_NEWADDR, flags, 0, 0}, {0}};
  *(struct ifaddrmsg *)address.body = (struct ifaddrmsg){AF_INET, 32, 0, RT_SCOPE_HOST, lo};
  put(&address, IFA_LOCAL, &old, 4);
  put(&address, IFA_ADDRESS, &old, 4);
  tell(&address, "adding the old address");
  struct ask rule = {{NLMSG_LENGTH(sizeof(struct fib_rule_hdr)), RTM_NEWRULE, flags, 0, 0}, {0}};
  *(struct fib_rule_hdr *)rule.body =
      (struct fib_rule_hdr){.family = AF_INET, .src_len = 32, .table = table, .action = FR_ACT_TO_TBL};
  put(&rule, FRA_SRC, &old, 4);
  put(&rule, FRA_TABLE, &table, 4);
  put(&rule, FRA_PRIORITY, &first, 4);
  tell(&rule, "adding a rule");
  struct ask route = {{NLMSG_LENGTH(sizeof(struct rtmsg)), RTM_NEWROUTE, flags, 0, 0}, {0}};
  *(struct rtmsg *)route.body = (struct rtmsg){.rtm_family = AF_INET,
                                               .rtm_dst_len = 32,
                                               .rtm_table = table,
                                               .rtm_protocol = RTPROT_BOOT,
                                               .rtm_scope = RT_SCOPE_HOST,
                                               .rtm_type = RTN_LOCAL};
  put(&route, RTA_DST, &client, 4);
  put(&route, RTA_OIF, &lo, 4);
  put(&route, RTA_TABLE, &table, 4);
  tell(&route, "adding a route");
}

static void set(int s, int option, int value) {
  must(setsockopt(s, IPPROTO_TCP, option, &value, sizeof value), "setting a TCP option");
}

static uint32_t sequence(int s, int queue) {
  uint32_t value;
  socklen_t size = sizeof value;
  set(s, TCP_REPAIR_QUEUE, queue);
  must(getsockopt(s, IPPROTO_TCP, TCP_QUEUE_SEQ, &value, &size), "reading a sequence number");
  return value;
}

static int found = -1;
static struct sockaddr_in here, there;
static int is_client(int fd) {
  socklen_t size = sizeof here, peer = sizeof there;
  if (getsockname(fd, (void *)&here, &size) || getpeername(fd, (void *)&there, &peer)) return 0;
  if (here.sin_family != AF_INET || here.sin_port != htons(POSTGRES)) return 0;
  found = fd;
  return 1;
}

static void stop(int pid) {
  must(kill(pid, SIGSTOP), "stopping the session");
  for (int tries = 0; tries < 5000; tries++) {
    char line[512] = "";
    FILE *stat = proc(pid, "stat");
    char *read = fgets(line, sizeof line, stat);
    fclose(stat);
    if (read && strstr(line, ") T ")) return;
    usleep(200);
  }
  errno = ETIMEDOUT;
  fail("stopping the session");
}

// The saved socket is Postgres's, but the new socket faces it. Its receive sequence space
// starts after the last byte acknowledged to Postgres, and its send credit is what Postgres
// advertised less the data it has already received since that advertisement.
static void restore_window(int peer, struct tcp_repair_window server, uint32_t next_send, uint32_t next_receive) {
  uint32_t used = next_send - server.rcv_wup;
  struct tcp_repair_window window = {
      .snd_wl1 = next_receive,
      .snd_wnd = used < server.rcv_wnd ? server.rcv_wnd - used : 0,
      .max_window = server.rcv_wnd,
      .rcv_wnd = server.snd_wnd,
      .rcv_wup = next_receive,
  };
  must(setsockopt(peer, IPPROTO_TCP, TCP_REPAIR_WINDOW, &window, sizeof window), "restoring the TCP window");
}

// Says which bytes of the connection the session had got and which of its own its client had, and returns the far end.
static int rebuild(int pid, uint32_t stamp, unsigned long long *got, unsigned long long *acknowledged,
                   int *outstanding) {
  const int one = 1;
  // It must not write while its socket is in repair mode: that would fail, and end the session.
  stop(pid);
  if (!sockets(pid, is_client)) {
    errno = ENOENT;
    fail("the client's connection");
  }
  int theirs = found, waiting;
  set(theirs, TCP_REPAIR, 1);
  uint32_t wrote = sequence(theirs, TCP_SEND_QUEUE), wants = sequence(theirs, TCP_RECV_QUEUE);
  set(theirs, TCP_REPAIR_QUEUE, TCP_NO_QUEUE);
  must(ioctl(theirs, SIOCOUTQ, &waiting), "reading how much is not acknowledged");
  struct tcp_repair_window window;
  socklen_t size = sizeof window;
  must(getsockopt(theirs, IPPROTO_TCP, TCP_REPAIR_WINDOW, &window, &size), "reading the TCP window");
  if (size != sizeof window) invalid("incomplete TCP window");
  struct tcp_info info = {0};
  size = sizeof info;
  must(getsockopt(theirs, IPPROTO_TCP, TCP_INFO, &info, &size), "reading the connection's state");
  set(theirs, TCP_REPAIR, -1);
  close(theirs);
  found = -1;

  route_home(here.sin_addr.s_addr, there.sin_addr.s_addr);
  int peer = must(socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0), "making a socket");
  must(setsockopt(peer, SOL_IP, IP_TRANSPARENT, &one, sizeof one), "taking the client's address");
  must(setsockopt(peer, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one), "taking the client's address");
  set(peer, TCP_REPAIR, 1);
  set(peer, TCP_REPAIR_QUEUE, TCP_SEND_QUEUE);
  set(peer, TCP_QUEUE_SEQ, wants);
  set(peer, TCP_REPAIR_QUEUE, TCP_RECV_QUEUE);
  set(peer, TCP_QUEUE_SEQ, wrote - waiting);
  must(bind(peer, (void *)&there, sizeof there), "taking the client's address");
  must(connect(peer, (void *)&here, sizeof here), "joining the connection");
  struct tcp_repair_opt options[4];
  int n = 0;
  if (info.tcpi_options & TCPI_OPT_WSCALE)
    options[n++] = (struct tcp_repair_opt){3, info.tcpi_rcv_wscale | info.tcpi_snd_wscale << 16};
  options[n++] = (struct tcp_repair_opt){2, 1400};
  if (info.tcpi_options & TCPI_OPT_SACK) options[n++] = (struct tcp_repair_opt){4, 0};
  if (info.tcpi_options & TCPI_OPT_TIMESTAMPS) options[n++] = (struct tcp_repair_opt){8, 0};
  must(setsockopt(peer, IPPROTO_TCP, TCP_REPAIR_OPTIONS, options, n * sizeof *options), "setting the TCP options");
  // An odd one would make its clock count microseconds.
  if (info.tcpi_options & TCPI_OPT_TIMESTAMPS) set(peer, TCP_TIMESTAMP, stamp & ~1u);
  restore_window(peer, window, wants, wrote - waiting);
  set(peer, TCP_REPAIR, 0);
  set(peer, TCP_NODELAY, 1);
  *got = info.tcpi_bytes_received;
  *acknowledged = info.tcpi_bytes_acked;
  *outstanding = waiting;
  return peer;
}

static pid_t psql;

// Until the sessions are handed over, the copy must be quick to look at: only the postmaster and the psql keep their
// priority, and with the postmaster every new session.
static uid_t stand_back(int pid, int server) {
  char path[64];
  struct stat own;
  int postmaster = 0;
  snprintf(path, sizeof path, "/proc/%d", pid);
  must(stat(path, &own), path);
  FILE *line = proc(pid, "stat");
  int read = fscanf(line, "%*d (%*[^)]) %*c %d", &postmaster);
  fclose(line);
  if (read != 1) fail("the postmaster's id");
  must(setpriority(PRIO_USER, own.st_uid, 19), "lowering the priority");
  const int quick[] = {postmaster, server, psql};
  for (int i = 0; i < 3; i++) must(setpriority(PRIO_PROCESS, quick[i], 0), "keeping the priority");
  return own.st_uid;
}

// One piece of what there is to read. No: one of the two is closed.
static int piece(int from, int to) {
  static char buffer[1 << 16];
  ssize_t got = read(from, buffer, sizeof buffer);
  for (ssize_t done = 0, sent; done < got; done += sent) {
    sent = write(to, buffer + done, got - done);
    if (sent <= 0) return 0;
  }
  return got > 0;
}

static void join(int host, int pid, uint32_t stamp, int server) {
  unsigned long long got, acknowledged;
  int waiting;
  char go;
  if (!setjmp(next)) {
    uid_t postgres = stand_back(pid, server);
    int peer = rebuild(pid, stamp, &got, &acknowledged, &waiting);
    kill(pid, SIGCONT);
    dprintf(host, "%llu %llu %d\n", got, acknowledged, waiting);
    if (read(host, &go, 1) == 1 && go == 'G') {
      setpriority(PRIO_USER, postgres, 0);
      // A process for each direction, so that neither can hold up the other.
      pid_t other = fork();
      if (!other) {
        while (piece(host, peer)) {}
        _exit(0);
      }
      while (other > 0 && piece(peer, host)) {}
    }
  } else {
    const int off = -1;
    if (found >= 0) setsockopt(found, IPPROTO_TCP, TCP_REPAIR, &off, sizeof off);
    kill(pid, SIGCONT);
    dprintf(host, "- %s\n", why);
  }
  shutdown(host, SHUT_RDWR);
  // The far end stays open for as long as the copy lives: a session that is told that its client has left would end, and
  // drop its temporary tables.
  for (;;) pause();
}

// Reads the order. It comes at once, or whoever has connected isn't pgfork.
static char *order(int host, const char *token) {
  static char line[4096];
  const struct timeval patience = {1, 0}, none = {0, 0};
  const int one = 1, every = 5, times = 3;
  const time_t began = time(0);
  size_t have = 0, secret = strlen(token);
  setsockopt(host, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  // In a branch that is made meanwhile, the other end of the connection doesn't exist. This finds out.
  setsockopt(host, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof one);
  setsockopt(host, IPPROTO_TCP, TCP_KEEPIDLE, &every, sizeof every);
  setsockopt(host, IPPROTO_TCP, TCP_KEEPINTVL, &every, sizeof every);
  setsockopt(host, IPPROTO_TCP, TCP_KEEPCNT, &times, sizeof times);
  setsockopt(host, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof patience);
  while (have < sizeof line - 1 && time(0) < began + 3 && read(host, line + have, 1) == 1 && line[have] != '\n') have++;
  setsockopt(host, SOL_SOCKET, SO_RCVTIMEO, &none, sizeof none);
  line[have] = 0;
  return have > secret && !memcmp(line, token, secret) && line[secret] == ' ' ? line + secret + 1 : "";
}

static void carry_out(int host, char *order) {
  int pid, server;
  uint32_t stamp;
  if (sscanf(order, "join %d %u %d", &pid, &stamp, &server) == 3) return join(host, pid, stamp, server);
  if (sscanf(order, "look %d", &server) != 1) return;
  setpriority(PRIO_PROCESS, psql, -20);
  setpriority(PRIO_PROCESS, server, -20);
  dup2(host, STDOUT_FILENO);
  strtok(order, " ");
  strtok(0, " ");
  for (char *volatile word; (word = strtok(0, " "));) {
    if (!setjmp(next)) {
      look(atoi(word));
    } else if (kill(atoi(word), 0)) {
      printf("%s - it has just ended\n", word);
    } else {
      printf("%s - its memory could not be read: %s\n", word, why);
    }
  }
  fflush(stdout);
}

// Starts psql as the user that Postgres runs as, whom it lets in without a password.
static void start_psql(int *in, int *out) {
  int to[2], from[2];
  struct stat own;
  must(pipe2(to, O_CLOEXEC), "making a pipe");
  must(pipe2(from, O_CLOEXEC), "making a pipe");
  must(stat("/proc/1", &own), "/proc/1");
  psql = must(fork(), "starting psql");
  if (!psql) {
    dup2(to[0], STDIN_FILENO);
    dup2(from[1], STDOUT_FILENO);
    dup2(from[1], STDERR_FILENO);
    signal(SIGPIPE, SIG_DFL);
    signal(SIGCHLD, SIG_DFL);
    if (!setgroups(0, 0) && !setgid(own.st_gid) && !setuid(own.st_uid))
      execlp("psql", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", "postgres", (char *)0);
    perror("psql");
    _exit(1);
  }
  close(to[0]);
  close(from[1]);
  *in = to[1];
  *out = from[0];
}

// Wait for the psql even when calibration failed. Postgres must not inherit our children.
static void finish_psql(int in, int out) {
  close(in);
  close(out);
  while (wait(0) > 0 || errno == EINTR) {}
}

int main(void) {
  const int one = 1, gone = 20000;
  const char *token = getenv("TOKEN");
  char self[256] = "";
  if (readlink("/proc/self/exe", self, sizeof self - 1) > 0) unlink(self);
  if (!token || !*token) return 2;
  unsetenv("TOKEN");
  if (setjmp(next)) return fprintf(stderr, "%s\n", why), 1;
  signal(SIGPIPE, SIG_IGN);
  signal(SIGCHLD, SIG_IGN);
  int door = must(socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0), "making a socket"), in, out;
  must(setsockopt(door, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one), "making a socket");
  struct sockaddr_in any = {.sin_family = AF_INET, .sin_port = htons(PORT)};
  int taken;
  // The helper of the move before this one may be just ending.
  for (int tries = 0; (taken = bind(door, (void *)&any, sizeof any)) && tries < 100; tries++) usleep(10000);
  must(taken, "taking the port");
  must(listen(door, 128), "taking the port");
  start_psql(&in, &out);
  if (setjmp(next)) {
    close(door);
    finish_psql(in, out);
    return fprintf(stderr, "%s\n", why), 1;
  }
  calibrate(in, out);
  puts("ready");
  fflush(stdout);
  // pgfork gives up connecting after 16 s. Free the port soon after, or the next move is refused.
  struct pollfd on[] = {{door, POLLIN, 0}, {-1, POLLIN, 0}, {-1, POLLIN, 0}};
  while (poll(on, 3, on[2].fd < 0 ? 20000 : -1) > 0) {
    if (on[1].revents && !piece(out, on[2].fd)) break;
    if (on[2].revents && !piece(on[2].fd, in)) break;
    int host = on[0].revents ? accept4(door, 0, 0, SOCK_CLOEXEC) : -1;
    if (host < 0) continue;
    char *what = order(host, token);
    if (!strcmp(what, "sql")) {
      // Keepalives are not sent while a byte waits for its acknowledgement. Then this ends the connection.
      setsockopt(host, IPPROTO_TCP, TCP_USER_TIMEOUT, &gone, sizeof gone);
      if (on[2].fd >= 0) close(on[2].fd);
      on[1].fd = out;
      on[2].fd = host;
      continue;
    }
    if (*what && !fork()) {
      close(door);
      close(in);
      close(out);
      if (on[2].fd >= 0) close(on[2].fd);
      carry_out(host, what);
      _exit(0);
    }
    close(host);
  }
  close(door);
  if (on[2].fd >= 0) close(on[2].fd);
  finish_psql(in, out);
  return 0;
}
