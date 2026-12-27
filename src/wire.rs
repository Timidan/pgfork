//! Follows the messages of a connection without encryption, whatever the size of the pieces they come in.

/// How much of a message is looked at: a Z's status, a session's key, the first words of a C, the code in an E.
const KEPT: usize = 64;
/// Every message begins with its kind, one byte, and its length, four bytes that count themselves too.
const HEAD: usize = 5;

/// One direction of a connection, cut into messages.
#[derive(Clone)]
struct Cutter {
    kept: [u8; KEPT],
    come: usize,
}

/// A message, or a part of one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Piece<'a> {
    pub kind: u8,
    pub raw: &'a [u8],
    pub first: bool,
    pub last: bool,
}

impl Cutter {
    const NEW: Self = Self { kept: [0; KEPT], come: 0 };

    fn length(&self) -> usize {
        1 + u32::from_be_bytes([self.kept[1], self.kept[2], self.kept[3], self.kept[4]]) as usize
    }

    fn done(&self) -> bool {
        self.come >= HEAD && self.come >= self.length()
    }

    /// The beginning of the message's body.
    fn body(&self) -> &[u8] {
        &self.kept[HEAD..self.come.clamp(HEAD, KEPT)]
    }

    fn cut<'a>(&mut self, data: &mut &'a [u8]) -> Option<Piece<'a>> {
        if data.is_empty() {
            return None;
        }
        if self.done() {
            *self = Self::NEW;
        }
        let (all, first) = (*data, self.come == 0);
        self.take(data, HEAD);
        if self.come >= HEAD {
            self.take(data, self.length());
        }
        let raw = &all[..all.len() - data.len()];
        Some(Piece { kind: self.kept[0], raw, first, last: self.done() })
    }

    fn take(&mut self, data: &mut &[u8], end: usize) {
        let (piece, rest) = data.split_at(data.len().min(end.saturating_sub(self.come)));
        let room = &mut self.kept[self.come.min(KEPT)..];
        let kept = piece.len().min(room.len());
        room[..kept].copy_from_slice(&piece[..kept]);
        self.come += piece.len();
        *data = rest;
    }
}

/// What Postgres says.
#[derive(Clone)]
pub struct Answers {
    cutter: Cutter,
    /// How many answers have ended, the greeting included.
    pub ended: usize,
    /// What the last end said: `I` is outside a transaction.
    pub status: u8,
    /// Its process ID and its secret, as a cancel request names them.
    pub key: Option<Vec<u8>>,
    /// This answer said that a statement is done.
    pub completed: bool,
    /// One that ended a transaction block.
    pub block_ended: bool,
    /// The code of an error that came, and no such word after it.
    pub error: Option<[u8; 5]>,
}

impl Answers {
    pub const NEW: Self =
        Self { cutter: Cutter::NEW, ended: 0, status: 0, key: None, completed: false, block_ended: false, error: None };

    pub fn pid(&self) -> Option<i32> {
        self.key.as_deref()?.first_chunk().map(|pid| i32::from_be_bytes(*pid))
    }

    /// Nothing has come since the last end.
    fn between(&self) -> bool {
        self.cutter.done() && self.cutter.kept[0] == b'Z'
    }

    /// The answer that is coming has said already that its statement is done, or has begun to.
    pub fn ending(&self) -> bool {
        let begun = self.cutter.come > 0 && !self.cutter.done() && matches!(self.cutter.kept[0], b'C' | b's' | b'Z');
        begun || self.completed && !self.between()
    }

    pub fn cut<'a>(&mut self, data: &mut &'a [u8]) -> Option<Piece<'a>> {
        // The last one's facts are good until the next message begins.
        let between = self.between();
        let piece = self.cutter.cut(data)?;
        if between {
            (self.completed, self.block_ended, self.error) = (false, false, None);
        }
        if piece.last {
            let body = self.cutter.body();
            match piece.kind {
                b'K' => self.key = Some(body.to_vec()),
                b'C' | b's' => {
                    (self.completed, self.error) = (true, None);
                    self.block_ended |= body.starts_with(b"COMMIT") || body.starts_with(b"ROLLBACK");
                }
                b'E' => {
                    let code = body.split(|byte| *byte == 0).find_map(|field| field.strip_prefix(b"C"));
                    self.error = code.and_then(|code| code.try_into().ok()).or(Some(*b"XX000"));
                }
                b'Z' => (self.ended, self.status) = (self.ended + 1, body.first().copied().unwrap_or(0)),
                _ => {}
            }
        }
        Some(piece)
    }
}

/// The two forms of a request that runs one statement and nothing after it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Form {
    Simple,
    Extended,
}

/// What the messages since the last complete request amount to.
#[derive(Clone, Copy, PartialEq)]
enum Coming {
    Nothing,
    Prepares,
    Executes,
    Other,
}

/// What the client says after its start-up message.
#[derive(Clone)]
pub struct Requests {
    cutter: Cutter,
    /// How many requests have come. Each gets one end of an answer.
    pub asked: usize,
    coming: Coming,
    last: Option<Form>,
}

impl Requests {
    pub const NEW: Self = Self { cutter: Cutter::NEW, asked: 0, coming: Coming::Nothing, last: None };

    pub fn cut<'a>(&mut self, data: &mut &'a [u8]) -> Option<Piece<'a>> {
        let piece = self.cutter.cut(data)?;
        if piece.last {
            use Coming::*;
            // After the Execute only the portal without a name may be closed, which goes with the transaction anyway.
            // Anything else would stay open at home, because a cancel skips the rest of the request there.
            let nameless = self.cutter.body() == b"P\0";
            self.coming = match (piece.kind, self.coming) {
                (b'Q' | b'S' | b'F', coming) => {
                    self.asked += 1;
                    self.last = match (piece.kind, coming) {
                        (b'Q', Nothing) => Some(Form::Simple),
                        (b'S', Executes) => Some(Form::Extended),
                        _ => None,
                    };
                    Nothing
                }
                // A password, and the data of a COPY.
                (b'p' | b'd' | b'c' | b'f', coming) => coming,
                (b'P' | b'B' | b'D' | b'C' | b'H', Nothing | Prepares) => Prepares,
                (b'E', Nothing | Prepares) => Executes,
                (b'D' | b'H', Executes) => Executes,
                (b'C', Executes) if nameless => Executes,
                _ => Other,
            };
        }
        Some(piece)
    }
}

/// Both directions.
#[derive(Clone)]
pub struct Wire {
    pub asks: Requests,
    pub says: Answers,
    /// The last request that was on its way when the client cancelled.
    cancelled: usize,
}

impl Wire {
    pub const NEW: Self = Self { asks: Requests::NEW, says: Answers::NEW, cancelled: 0 };

    /// The client cancels what runs now, which may be any of those on their way.
    pub fn cancel(&mut self) {
        self.cancelled = self.asks.asked + (self.asks.coming != Coming::Nothing) as usize;
    }

    /// The client may have cancelled what the next answer is for.
    pub fn cancelled(&self) -> bool {
        self.says.ended <= self.cancelled
    }

    /// A request has no complete answer yet. The greeting's end counts as an answer to nothing.
    pub fn open(&self) -> bool {
        self.asks.asked >= self.says.ended
    }

    /// The form of the open request, if it is the only one, has come completely, runs one statement, and began outside a
    /// transaction.
    pub fn single(&self) -> Option<Form> {
        let whole = self.asks.coming == Coming::Nothing && (self.asks.cutter.done() || self.asks.cutter.come == 0);
        self.asks.last.filter(|_| whole && self.says.status == b'I' && self.asks.asked == self.says.ended)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(kind: u8, body: &[u8]) -> Vec<u8> {
        [&[kind][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat()
    }

    #[test]
    fn the_size_of_the_pieces_makes_no_difference() {
        let said = [
            message(b'R', &[0; 4]),
            message(b'K', &[0, 0, 1, 2, 9, 9, 9, 9]),
            message(b'Z', b"I"),
            message(b'D', &[7; 300]),
            message(b'C', b"SELECT 1\0"),
            message(b'E', b"SERROR\0VERROR\0C57014\0Mcanceling statement due to user request\0\0"),
        ]
        .concat();
        let mut seed = 1u32;
        for _ in 0..200 {
            let (mut says, mut rest, mut again, mut lasts) = (Answers::NEW, &said[..], Vec::new(), 0);
            while !rest.is_empty() {
                seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                let (mut data, later) = rest.split_at(rest.len().min((seed >> 16) as usize % 90 + 1));
                while let Some(piece) = says.cut(&mut data) {
                    again.extend_from_slice(piece.raw);
                    lasts += piece.last as usize;
                }
                rest = later;
            }
            assert_eq!((again == said, lasts, says.ended, says.status), (true, 6, 1, b'I'));
            assert_eq!((says.pid(), says.completed, says.error), (Some(258), true, Some(*b"57014")));
        }
    }

    #[test]
    fn an_answer_is_ending_once_the_first_byte_of_its_last_words_has_come() {
        let (row, last, mut says) = (message(b'D', b"x"), message(b'C', b"SELECT 1\0"), Answers::NEW);
        while says.cut(&mut &row[..]).is_some_and(|piece| !piece.last) {}
        assert!(!says.ending());
        says.cut(&mut &last[..1]);
        assert!(says.ending());
    }

    #[test]
    fn a_cancel_is_for_what_is_on_its_way() {
        let mut wire = Wire::NEW;
        let ends =
            |wire: &mut Wire| while wire.says.cut(&mut &message(b'Z', b"I")[..]).is_some_and(|piece| !piece.last) {};
        let asks = |wire: &mut Wire, kind| {
            while wire.asks.cut(&mut &message(kind, b"")[..]).is_some_and(|piece| !piece.last) {}
        };
        ends(&mut wire);
        wire.cancel();
        assert!(!wire.cancelled());
        // Two requests, and no Sync has followed the Execute of the second yet. A third comes later.
        asks(&mut wire, b'Q');
        asks(&mut wire, b'E');
        wire.cancel();
        asks(&mut wire, b'S');
        asks(&mut wire, b'Q');
        assert!(wire.cancelled());
        ends(&mut wire);
        assert!(wire.cancelled());
        ends(&mut wire);
        assert!(!wire.cancelled());
    }

    #[test]
    fn only_one_complete_statement_is_single() {
        let single = |kinds: &[(u8, &[u8])]| {
            let mut wire = Wire::NEW;
            while wire.says.cut(&mut &message(b'Z', b"I")[..]).is_some_and(|piece| !piece.last) {}
            for (kind, body) in kinds {
                let sent = message(*kind, body);
                let mut data = &sent[..];
                while wire.asks.cut(&mut data).is_some() {}
            }
            wire.single()
        };
        let (parse, bind, run, sync) = ((b'P', &b"x"[..]), (b'B', &b"x"[..]), (b'E', &b"x"[..]), (b'S', &b""[..]));
        assert_eq!(single(&[(b'Q', b"select 1\0")]), Some(Form::Simple));
        assert_eq!(single(&[parse, bind, (b'D', b"P\0"), run, (b'C', b"P\0"), sync]), Some(Form::Extended));
        assert_eq!(single(&[parse, bind, run, (b'C', b"Sone\0"), sync]), None);
        assert_eq!(single(&[parse, bind, run, (b'C', b"Pheld\0"), sync]), None);
        assert_eq!(single(&[parse, bind, run, run, sync]), None);
        assert_eq!(single(&[parse, bind, run]), None);
        assert_eq!(single(&[(b'Q', b"select 1\0"), (b'Q', b"select 2\0")]), None);
        assert_eq!(single(&[]), None);
    }
}
