#![cfg(unix)] // Windows: tests/windows.rs

mod common;

use common::*;
use serde_json::{Value, json};

#[test]
fn network_update_refuses_without_making_any_request() {
    let mut s = Session::new();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    s.env.push(("TORCHO_RELEASES_URL".into(), format!("http://127.0.0.1:{port}")));
    for args in [
        &["update"][..],
        &["update", "--version", "9.9.9"][..],
        &["update", "--force"][..],
        &["update", "--version", "9.9.9", "--force"][..],
    ] {
        let (_, e) = s.err(&[&["--json"], args].concat());
        assert_eq!(e["error"]["kind"], "unavailable", "{e}");
        let hint = e["error"]["hint"].as_str().unwrap();
        assert!(hint.contains("install.sh"), "hint names the GitHub install script: {hint}");
        assert!(hint.contains("scripts/install-local.sh"), "hint names the source install script: {hint}");
    }
    listener.set_nonblocking(true).unwrap();
    assert!(listener.accept().is_err(), "network update must not connect to the release server");
    assert!(!s.connect_ok(), "the refusal must not start a core");
}

#[test]
fn an_install_in_a_read_only_folder_explains_how_to_update_it() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return; // Root can replace files in read-only directories.
    }
    let mut s = Session::new();
    let dir = s.root.join("bin");
    std::fs::create_dir(&dir).unwrap();
    s.bin = dir.join("herdr-core");
    std::fs::copy(test_bin(), &s.bin).unwrap();
    s.env.push(("PATH".into(), format!("{}:/usr/bin:/bin", dir.display())));
    s.json(&["server", "start"]);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let status = s.cmd().args(["server", "status"]).output().unwrap();
    let update = s.cmd().args(["update", "--from"]).arg(test_bin()).output().unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["installed_by"], "system package manager");
    let error: Value = serde_json::from_slice(&update.stderr).unwrap();
    assert!(!update.status.success());
    assert_eq!(error["error"]["kind"], "refused", "{error}");
    assert_eq!(error["error"]["message"], format!("{} isn't writable by you", dir.canonicalize().unwrap().display()));
    assert_eq!(error["error"]["hint"], "update herdr-core the way it was installed (package manager, or sudo)");
}

#[test]
fn update_from_a_file_swaps_hc_and_keeps_everything_running() {
    let mut s = Session::new();
    s.env.push(("HC_SESSION_VALUE".into(), "original".into()));
    let dir = s.root.join("bin");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy(test_bin(), dir.join("herdr-core")).unwrap();
    std::os::unix::fs::symlink("herdr-core", dir.join("hc")).unwrap();
    s.env.push(("PATH".into(), format!("{}:/usr/bin:/bin", dir.display())));
    s.bin = dir.join("hc"); // run as `hc`, the way people do
    s.json(&["server", "start"]);
    let t = run(&s, &["sh", "-c", "echo before; while read l; do echo got-$l; done"]);
    let pid = s.json(&["server", "status"])["pid"].clone();

    let out = s
        .cmd()
        .env("NO_COLOR", "1")
        .env("HC_SESSION_VALUE", "updater")
        .env("HC_UPDATER_ONLY", "leaked")
        .args(["update", "--from"])
        .arg(test_bin())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let r: Value = serde_json::from_slice(&out.stdout).unwrap();
    let real = std::fs::canonicalize(dir.join("herdr-core")).unwrap(); // macOS: /var is /private/var
    assert_eq!(r["path"], real.display().to_string(), "the file hc runs from, not the link: {r}");
    assert!(r["was"].as_str().unwrap().starts_with("hc ") && r["now"].as_str().unwrap().starts_with("hc "), "{r}");
    assert_eq!(r["restarted"], true);
    assert_ne!(s.json(&["server", "status"])["pid"], pid, "a new core runs");
    assert!(dir.join("hc").is_symlink(), "the link stays a link");
    s.json(&["send", &t, "after"]);
    wait_until("the terminal still answers", || text(&s, &t).contains("got-after"));
    let probe = "printf 'ENV:%s|%s|%s\\n' \"${NO_COLOR-unset}\" \"$HC_SESSION_VALUE\" \"${HC_UPDATER_ONLY-unset}\"";
    let out = s.hc(&["run", "sh", "-c", probe]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("ENV:unset|original|unset"), "{out:?}");
    let stream = herdr_core::platform::connect(&s.socket()).unwrap();
    let terminal = herdr_core::client::call(
        &stream,
        "terminal.run",
        json!({
            "argv": ["sh", "-c", probe],
            "env": {"NO_COLOR": "1", "HC_SESSION_VALUE": "override"},
        }),
    )
    .unwrap();
    wait_until("per-terminal environment override", || {
        text(&s, terminal["address"].as_str().unwrap()).contains("ENV:1|override|unset")
    });

    let older = s.root.join("older");
    std::fs::write(&older, "#!/bin/sh\necho 'hc 0.0.1'\n").unwrap();
    std::fs::set_permissions(&older, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let (_, e) = s.err(&["--json", "update", "--from", older.to_str().unwrap()]);
    assert_eq!(e["error"]["kind"], "refused", "never older by accident: {e}");
    let junk = s.root.join("junk");
    std::fs::write(&junk, "not a program").unwrap();
    assert_eq!(s.err(&["--json", "update", "--from", junk.to_str().unwrap()]).1["error"]["kind"], "refused");
    assert!(
        std::fs::read_dir(&dir).unwrap().all(|e| !e.unwrap().file_name().to_string_lossy().contains(".new")),
        "no leftovers"
    );
}

#[test]
fn running_the_new_binary_with_from_itself_updates_installed_hc_or_refuses() {
    use std::os::unix::fs::PermissionsExt;
    let mut s = Session::new();
    let fake_bin = s.root.join("fake-bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    let unrelated_path = fake_bin.join("hc");
    std::fs::write(&unrelated_path, "#!/bin/sh\necho not-hc\n").unwrap();
    std::fs::set_permissions(&unrelated_path, PermissionsExt::from_mode(0o755)).unwrap();
    s.env.push(("PATH".into(), format!("{}:/usr/bin:/bin", fake_bin.display())));

    let installed_dir = s.root.join(".local/bin");
    std::fs::create_dir_all(&installed_dir).unwrap();
    let unrelated_local = installed_dir.join("hc");
    std::fs::write(&unrelated_local, "#!/bin/sh\necho also-not-hc\n").unwrap();
    std::fs::set_permissions(&unrelated_local, PermissionsExt::from_mode(0o755)).unwrap();

    let staged = s.root.join("new/herdr-core");
    std::fs::create_dir_all(staged.parent().unwrap()).unwrap();
    std::fs::copy(test_bin(), &staged).unwrap();
    s.bin = staged.clone();

    // Case 1: no running core and no real hc in $HOME/.local/bin -> refuses (never overwrites --from or unrelated hc).
    let (_, refused) = s.err(&["--json", "update", "--from", staged.to_str().unwrap()]);
    assert_eq!(refused["error"]["kind"], "refused", "{refused}");
    assert!(refused["error"]["message"].as_str().unwrap().contains("refusing to replace it in place"), "{refused}");
    assert_eq!(std::fs::read_to_string(&unrelated_path).unwrap(), "#!/bin/sh\necho not-hc\n");
    assert_eq!(std::fs::read_to_string(&unrelated_local).unwrap(), "#!/bin/sh\necho also-not-hc\n");

    // Case 2: a core runs from a custom folder -> redirects via the running core's exe, restarts from it,
    // and deleting --from afterward does not break spawning new terminals.
    let custom = s.root.join("custom/herdr-core");
    std::fs::create_dir_all(custom.parent().unwrap()).unwrap();
    std::fs::copy(test_bin(), &custom).unwrap();
    s.bin = custom.clone();
    s.json(&["server", "start"]);
    let pid_before = s.json(&["server", "status"])["pid"].clone();

    s.bin = staged.clone();
    let updated = s.json(&["update", "--from", staged.to_str().unwrap(), "--force"]);
    assert_eq!(updated["path"], custom.canonicalize().unwrap().display().to_string(), "{updated}");
    assert_eq!(updated["restarted"], true, "{updated}");
    assert_ne!(updated["pid"], pid_before);
    assert!(staged.is_file(), "source file must remain intact");
    assert_eq!(std::fs::read_to_string(&unrelated_path).unwrap(), "#!/bin/sh\necho not-hc\n");
    assert_eq!(std::fs::read_to_string(&unrelated_local).unwrap(), "#!/bin/sh\necho also-not-hc\n");

    std::fs::remove_file(&staged).unwrap();
    s.bin = custom;
    let run_out = s.hc(&["run", "sh", "-c", "echo after-delete"]);
    assert!(run_out.status.success(), "{}", String::from_utf8_lossy(&run_out.stderr));
    assert!(String::from_utf8_lossy(&run_out.stdout).contains("after-delete"));
    s.json(&["server", "stop"]);

    // Case 3: core stopped, real hc exists in $HOME/.local/bin -> updates that binary and starts core from it.
    let installed = installed_dir.join("herdr-core");
    std::fs::copy(test_bin(), &installed).unwrap();
    std::fs::copy(test_bin(), &staged).unwrap();
    s.bin = staged.clone();
    let updated = s.json(&["update", "--from", staged.to_str().unwrap(), "--force"]);
    assert_eq!(updated["path"], installed.canonicalize().unwrap().display().to_string(), "{updated}");
    assert_eq!(updated["restarted"], false, "{updated}");
    std::fs::remove_file(&staged).unwrap();
    s.bin = installed;
    let run_out = s.hc(&["run", "sh", "-c", "echo after-stopped-update"]);
    assert!(run_out.status.success(), "{}", String::from_utf8_lossy(&run_out.stderr));
    assert!(String::from_utf8_lossy(&run_out.stdout).contains("after-stopped-update"));
}
