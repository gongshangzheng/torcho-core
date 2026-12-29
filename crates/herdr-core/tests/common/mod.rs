#![allow(dead_code)]

pub mod binary;
pub mod framed;
pub mod holder;
pub mod orchestration;
mod reap;

pub use binary::test_bin;

use serde_json::Value;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

/// A program that prints every byte it receives as hex, one at a time
/// (GNU and BSD alike; plain od waits for 16 bytes).
pub const BYTES: &str = "stty raw -echo; while :; do dd bs=1 count=1 2>/dev/null | od -An -tx1; done";

/// The folder tests put their scratch data in: `HC_TEST_TMPDIR` if set, else
/// /var/tmp, whose short path keeps socket paths under the macOS limit.
pub fn test_tmp() -> PathBuf {
    std::env::var_os("HC_TEST_TMPDIR").map_or_else(|| "/var/tmp".into(), Into::into)
}

/// Host PATH without any directory under the real user HOME that holds `hc` or `herdr-core`,
/// so isolated test sessions never discover the host's installed binary.
fn isolated_path() -> std::ffi::OsString {
    let real_home = std::env::var_os("HOME").map(PathBuf::from);
    let kept: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| {
            std::env::split_paths(&p)
                .filter(|dir| {
                    let under_home = real_home.as_ref().is_some_and(|h| dir.starts_with(h));
                    !(under_home && (dir.join("hc").exists() || dir.join("herdr-core").exists()))
                })
                .collect()
        })
        .unwrap_or_default();
    std::env::join_paths(kept).unwrap_or_default()
}

/// Watchdog limit for a test binary: `HC_TEST_WATCHDOG_S` overrides the per-target default,
/// and `distribution` gets 300 s because its 23 sessions run near the 120 s default.
pub fn watchdog_limit_secs(env_override: Option<&str>, exe_name: Option<&str>) -> Result<u64, String> {
    if let Some(raw) = env_override {
        return raw
            .parse::<u64>()
            .ok()
            .filter(|&secs| secs > 0)
            .ok_or_else(|| format!("HC_TEST_WATCHDOG_S must be a positive integer number of seconds, got {raw:?}"));
    }
    let name = exe_name.unwrap_or_default();
    let name = name.strip_suffix(".exe").unwrap_or(name);
    let base = match name.rsplit_once('-') {
        Some((head, tail)) if tail.len() == 16 && tail.bytes().all(|b| b.is_ascii_hexdigit()) => head,
        _ => name,
    };
    Ok(if base == "distribution" { 300 } else { 120 })
}

/// An isolated core: its own HC_SESSION and XDG dirs under [`test_tmp`].
pub struct Session {
    pub root: PathBuf,
    pub env: Vec<(String, String)>,
    pub bin: PathBuf,
}

impl Session {
    pub fn new() -> Session {
        static N: AtomicU32 = AtomicU32::new(0);
        static WATCHDOG: std::sync::Once = std::sync::Once::new();
        // A hung test should fail in seconds, not stall the suite.
        WATCHDOG.call_once(|| {
            let raw = std::env::var_os("HC_TEST_WATCHDOG_S");
            let env_override = raw.as_deref().map(|v| {
                v.to_str().unwrap_or_else(|| panic!("HC_TEST_WATCHDOG_S is not valid UTF-8: {v:?}"))
            });
            let exe = std::env::current_exe().ok().and_then(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()));
            let limit = watchdog_limit_secs(env_override, exe.as_deref()).unwrap_or_else(|e| panic!("{e}"));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(limit));
                eprintln!("test binary still running after {limit} s: cleaning up and aborting");
                // Abort skips every Drop, so end this binary's sessions here first.
                let ours = test_tmp().join(format!("hc-test-{}-", std::process::id()));
                let remaining = reap::finish(&ours, true);
                if !remaining.is_empty() {
                    eprintln!("test watchdog could not reap {remaining:?}");
                }
                for dir in std::fs::read_dir(test_tmp()).into_iter().flatten().flatten() {
                    if dir.path().as_os_str().as_encoded_bytes().starts_with(ours.as_os_str().as_encoded_bytes()) {
                        let _ = std::fs::remove_dir_all(dir.path());
                    }
                }
                std::process::abort();
            });
        });
        let root = test_tmp().join(format!("hc-test-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&root);
        for dir in ["run", "state", "config"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        // Sends don't wait for fake agents to settle unless a test asks.
        Session { root, env: vec![("HC_SETTLE_MS".into(), "0".into())], bin: test_bin().to_path_buf() }
    }

    pub fn cmd(&self) -> Command {
        self.program(&self.bin)
    }

    /// Any program with this session's environment (its HOME, XDG dirs, env).
    pub fn program(&self, program: impl AsRef<std::ffi::OsStr>) -> Command {
        let mut cmd = Command::new(program);
        cmd.current_dir(&self.root);
        cmd.env_clear()
            .env("TMPDIR", &self.root)
            .env("PATH", isolated_path())
            .env("HOME", &self.root)
            // Without it the core falls back to the account's login shell; zsh in an empty HOME waits in its new-user menu.
            .env("SHELL", "/bin/sh")
            .env("HC_SESSION", "test")
            .env("HC_TEST_ISOLATED", "1")
            .env("XDG_RUNTIME_DIR", self.root.join("run"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .envs(self.env.iter().cloned());
        cmd
    }

    pub fn hc(&self, args: &[&str]) -> Output {
        self.try_hc(args).unwrap()
    }

    /// Runs `hc`, retrying while a binary copied by a test is briefly held open by
    /// a process another test thread is starting ("text file busy").
    fn try_hc(&self, args: &[&str]) -> std::io::Result<Output> {
        let mut tries = 0;
        loop {
            match self.cmd().args(args).stdin(Stdio::null()).output() {
                Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) && tries < 50 => {
                    tries += 1;
                    std::thread::sleep(Duration::from_millis(10));
                }
                result => return result,
            }
        }
    }

    /// Runs `hc` with `input` piped into it.
    pub fn hc_input(&self, args: &[&str], input: &[u8]) -> Output {
        let mut cmd = self.cmd();
        cmd.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let input = input.to_vec();
        let feed = std::thread::spawn(move || drop(stdin.write_all(&input)));
        let out = child.wait_with_output().unwrap();
        feed.join().unwrap();
        out
    }

    /// Runs a command that must succeed and returns its JSON stdout.
    pub fn json(&self, args: &[&str]) -> Value {
        let out = self.hc(&[&["--json"], args].concat());
        assert!(out.status.success(), "hc {args:?} failed: {}\n{}", out.status, String::from_utf8_lossy(&out.stderr));
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("hc {args:?}: bad json ({e}): {}", String::from_utf8_lossy(&out.stdout)))
    }

    /// Runs a command that must fail; returns (exit code, JSON error from stderr).
    pub fn err(&self, args: &[&str]) -> (i32, Value) {
        let out = self.hc(args);
        assert!(!out.status.success(), "hc {args:?} unexpectedly succeeded");
        let err = serde_json::from_slice(&out.stderr)
            .unwrap_or_else(|e| panic!("hc {args:?}: bad json error ({e}): {}", String::from_utf8_lossy(&out.stderr)));
        (out.status.code().unwrap_or(-1), err)
    }

    pub fn socket(&self) -> PathBuf {
        self.root.join("run/herdr-core/test.sock")
    }

    pub fn connect_ok(&self) -> bool {
        UnixStream::connect(self.socket()).is_ok()
    }

    /// A raw plain-mode connection to an already running core.
    pub fn connect(&self) -> Conn {
        let stream = UnixStream::connect(self.socket()).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Conn { reader: BufReader::new(stream.try_clone().unwrap()), writer: stream }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.connect_ok() || !reap::members(&self.root, false).is_empty() {
            let _ = self.try_hc(&["server", "stop"]);
        }
        let remaining = reap::finish(&self.root, false);
        if !remaining.is_empty() {
            let note = format!("test session {:?}: could not reap {remaining:?}\n", self.root);
            eprint!("{note}");
            let log = std::fs::OpenOptions::new().create(true).append(true).open(test_tmp().join("hc-test-leaks.log"));
            let _ = log.and_then(|mut f| f.write_all(note.as_bytes()));
        }
        let _ = std::fs::remove_dir_all(&self.root);
        assert!(remaining.is_empty() || std::thread::panicking(), "processes outlived session cleanup: {remaining:?}");
    }
}

/// Reads plain-mode messages until one matches.
pub fn next_event(conn: &mut Conn, mut want: impl FnMut(&Value) -> bool) -> Value {
    loop {
        let mut line = String::new();
        conn.reader.read_line(&mut line).expect("a message");
        let msg: Value = serde_json::from_str(&line).unwrap();
        if want(&msg) {
            return msg;
        }
    }
}

pub struct Conn {
    pub reader: BufReader<UnixStream>,
    pub writer: UnixStream,
}

impl Conn {
    pub fn call(&mut self, id: u64, method: &str, params: Value) -> Value {
        let req = serde_json::json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        writeln!(self.writer, "{req}").unwrap();
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }
}

/// The env that points `local`'s core at a fake `ssh`: a target containing a host's name
/// runs the remote command as that session's machine would (its own HOME and
/// XDG dirs, `herdr-core` on PATH, nothing else from here); `nohc` is a
/// machine without hc; anything else can't be reached. `otp-` targets need a
/// login first (`<target> exit 0` asks for code 123456; ssh's master then lets
/// later calls in); `noisy-` targets print a banner before anything; `rc-`
/// targets end their shell startup with a non-zero status. While
/// `<local root>/down` exists, nothing can be reached. HC_TEST_SSH_DELAY
/// (seconds) makes every login take that long, like a real one.
pub fn fake_ssh(local: &Session, hosts: &[(&str, &Session)]) -> (String, String) {
    let mut cases = String::new();
    for (host, s) in hosts {
        let r = s.root.display();
        // `<root>/fakebin` first: a test can give a machine its own `uname`.
        let bin_dir = format!("{r}/fakebin:{}", s.bin.parent().unwrap().display());
        cases.push_str(&format!(
            "  *{host}*) cd '{r}' || exit; exec env -i HOME={r} TMPDIR={r} PATH={bin_dir}:/usr/bin:/bin HC_SESSION=test HC_TEST_ISOLATED=1 HC_SETTLE_MS=0 \
             XDG_RUNTIME_DIR={r}/run XDG_STATE_HOME={r}/state XDG_CONFIG_HOME={r}/config sh -c \"$*\" ;;\n"
        ));
    }
    let script = format!(
        "#!/bin/sh\ntarget=$1; shift\nok={root}/otp-ok\nsleep ${{HC_TEST_SSH_DELAY:-0}}\n\
         [ -e {root}/down ] && {{ echo \"ssh: connect to host $target port 22: Connection refused\" >&2; exit 255; }}\ncase \"$target\" in otp-*)\n  \
         if [ \"$*\" = 'exit 0' ]; then printf 'Verification code: '; read c; [ \"$c\" = 123456 ] || exit 255; touch $ok; exit 0; fi\n  \
         [ -e $ok ] || {{ echo \"$target: Permission denied (keyboard-interactive).\" >&2; exit 255; }} ;;\nesac\n\
         case \"$target\" in noisy-*) echo 'Welcome to rohan!' ;; esac\ncase \"$target\" in rc-*) set -- \"false; $*\" ;; esac\n\
         case \"$target\" in\n{cases}  *nohc*) exec env -i HOME=/nonexistent PATH=/usr/bin:/bin sh -c \"$*\" ;;\n  \
         *) echo \"ssh: Could not resolve hostname $target: Name or service not known\" >&2; exit 255 ;;\nesac\n",
        root = local.root.display()
    );
    let path = local.root.join("fake-ssh");
    std::fs::write(&path, script).unwrap();
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    ("HC_SSH".into(), path.display().to_string())
}

/// On a runner too loaded to keep fixed timings (CI): timing-only checks skip.
pub fn slow_runner() -> bool {
    std::env::var_os("HC_TEST_SLOW_RUNNER").is_some()
}

/// `hc run --bg <args>`: started, not waited on; returns the address.
pub fn run(s: &Session, args: &[&str]) -> String {
    s.json(&[&["run", "--bg"], args].concat())["address"].as_str().unwrap().to_string()
}

pub fn get(s: &Session, t: &str) -> Value {
    s.json(&["get", t])
}

/// Its text, with up to 100 lines of history.
pub fn text(s: &Session, t: &str) -> String {
    s.json(&["read", t, "--lines", "100"])["text"].as_str().unwrap().to_string()
}

/// A shell script with `r <report>` to send OSC 7501 and `w <name>` to wait for a file.
pub fn script(s: &Session, body: &str) -> String {
    format!(
        "r(){{ printf '\\033]7501;%s\\033\\\\' \"$1\"; }}; w(){{ while [ ! -e {}/$1 ]; do sleep 0.02; done; }}; {body}",
        s.root.display()
    )
}

pub fn as_parent(s: &Session, parent: &str, args: &[&str]) -> Value {
    let out = s.cmd().env("HC_TERMINAL_ID", parent).arg("--json").args(args).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout).unwrap()
}

pub fn named_core(name: &str) -> Session {
    let s = Session::new();
    let state = s.root.join("state/herdr-core/test");
    std::fs::create_dir_all(&state).unwrap();
    let info = serde_json::json!({"id": herdr_core::platform::random_hex(), "name": name});
    std::fs::write(state.join("core.json"), info.to_string()).unwrap();
    s
}

/// A named executable fixture, so reporting agents are distinct from root shells.
pub fn executable(s: &Session, source: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let path = s.root.join(format!("program-{}", N.fetch_add(1, Ordering::Relaxed)));
    std::fs::write(&path, source).unwrap();
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    path.to_str().unwrap().into()
}

/// Creates the file a script's `w <name>` waits for.
pub fn touch(s: &Session, name: &str) {
    std::fs::write(s.root.join(name), "").unwrap();
}

/// Writes hc to `to` as another build, the way an update brings one: on Linux
/// a copy is the same build, so the copy gets another linker build id.
pub fn write_new_build(to: &std::path::Path) {
    let mut exe = std::fs::read(test_bin()).unwrap();
    if let Some(note) = exe.windows(16).position(|w| w[12..] == *b"GNU\0" && w[8..12] == [3, 0, 0, 0]) {
        exe[note + 16] ^= 0xff;
    }
    std::fs::write(to, exe).unwrap();
    std::fs::set_permissions(to, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
}

pub fn wait_until(what: &str, ok: impl FnMut() -> bool) {
    wait_until_for(what, Duration::from_secs(10), ok);
}

pub fn wait_until_for(what: &str, timeout: Duration, mut ok: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ok() {
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub fn pid_alive(pid: i64) -> bool {
    unsafe { libc::kill(pid as i32, 0) == 0 }
}
