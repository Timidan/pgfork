//! Compiles `far-end.c` into one static program, which pgfork carries inside itself and runs in its VMs.

use std::env;
use std::path::Path;
use std::process::Command;

fn main() {
    let out = Path::new(&env::var_os("OUT_DIR").expect("cargo sets OUT_DIR")).join("far-end");
    let compiler = env::var("CC").unwrap_or_else(|_| "cc".into());
    let done = Command::new(&compiler)
        .args(["-std=gnu11", "-O2", "-Wall", "-Wextra", "-static", "-s", "far-end.c", "-o"])
        .arg(&out)
        .status();
    assert!(done.is_ok_and(|done| done.success()), "{compiler} could not compile far-end.c into a static program");
    println!("cargo::rerun-if-changed=far-end.c");
    println!("cargo::rerun-if-env-changed=CC");
}
