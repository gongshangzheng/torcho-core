use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

pub fn members(root: &Path, prefix: bool) -> Vec<i32> {
    let out = Command::new("/bin/ps").args(["-axo", "uid=,pid=,ppid=,stat="]).output().unwrap();
    assert!(out.status.success(), "/bin/ps: {:?}", out.stderr);
    let me = std::process::id() as i32;
    let uid = unsafe { libc::geteuid() };
    let text = String::from_utf8_lossy(&out.stdout);
    let processes: Vec<(i32, i32)> = text
        .lines()
        .filter_map(|line| {
            let mut row = line.split_whitespace();
            let owner = row.next()?.parse::<u32>().ok()?;
            let pid = row.next()?.parse().ok()?;
            let parent = row.next()?.parse().ok()?;
            (owner == uid && pid > 1 && pid != me && !row.next()?.starts_with('Z')).then_some((pid, parent))
        })
        .collect();
    let canonical_parent = root.parent().and_then(|p| p.canonicalize().ok()).map(|p| p.join(root.file_name().unwrap()));
    let matches = |path: &Path| {
        [Some(root), canonical_parent.as_deref()].into_iter().flatten().any(|root| {
            if prefix {
                path.as_os_str().as_encoded_bytes().starts_with(root.as_os_str().as_encoded_bytes())
            } else {
                path.starts_with(root)
            }
        })
    };
    let mut owned: Vec<_> =
        processes.iter().filter(|&&(pid, _)| belongs_to(pid, &matches)).map(|&(pid, _)| pid).collect();
    loop {
        let children: Vec<_> = processes
            .iter()
            .filter(|(pid, parent)| !owned.contains(pid) && owned.contains(parent))
            .map(|&(pid, _)| pid)
            .collect();
        if children.is_empty() {
            return owned;
        }
        owned.extend(children);
    }
}

fn belongs_to(pid: i32, matches: &impl Fn(&Path) -> bool) -> bool {
    use std::os::unix::ffi::OsStrExt;
    #[cfg(target_os = "macos")]
    let env = {
        let mut vnode: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
        let size = std::mem::size_of_val(&vnode) as i32;
        if unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDVNODEPATHINFO, 0, (&raw mut vnode).cast(), size) } == size {
            let cwd = unsafe { std::ffi::CStr::from_ptr(vnode.pvi_cdir.vip_path.as_ptr().cast()) };
            if matches(Path::new(std::ffi::OsStr::from_bytes(cwd.to_bytes()))) {
                return true;
            }
        }
        herdr_core::foreground::procargs(pid).map(|(_, env)| env)
    };
    #[cfg(not(target_os = "macos"))]
    let env = {
        if std::fs::read_link(format!("/proc/{pid}/cwd")).is_ok_and(|cwd| matches(&cwd)) {
            return true;
        }
        std::fs::read(format!("/proc/{pid}/environ")).ok()
    };
    env.is_some_and(|env| {
        env.split(|&b| b == 0).any(|var| {
            [b"XDG_STATE_HOME=".as_slice(), b"HOME="]
                .iter()
                .any(|key| var.strip_prefix(*key).is_some_and(|p| matches(Path::new(std::ffi::OsStr::from_bytes(p)))))
        })
    })
}

pub fn finish(root: &Path, prefix: bool) -> Vec<i32> {
    for (signal, grace) in [(None, 500), (Some(libc::SIGTERM), 500), (Some(libc::SIGKILL), 2000)] {
        let deadline = Instant::now() + Duration::from_millis(grace);
        loop {
            let pids = members(root, prefix);
            if pids.is_empty() {
                return pids;
            }
            if let Some(signal) = signal {
                for &pid in &pids {
                    unsafe { libc::kill(pid, signal) };
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
    members(root, prefix)
}
