//! macOS release orchestration, without production identities or credentials.
#![cfg(unix)]

mod common;

use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

#[test]
fn calendar_and_reminder_descriptions_cover_macos_13_and_14() {
    let plist = include_str!("../../../distribution/macos-Info.plist");
    for service in ["Calendars", "Reminders"] {
        for access in ["", "FullAccess"] {
            assert!(plist.contains(&format!("<key>NS{service}{access}UsageDescription</key>")));
        }
    }
}

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let root = common::test_tmp().join(format!(
            "hc-macos-distribution-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).unwrap();
        Self { root }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn stub(s: &Scratch, name: &str, body: &str) {
    let path = s.root.join("tools").join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, format!("#!/bin/sh\nprintf '%s\\n' \"{name} $*\" >> \"$CALLS\"\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn script(s: &Scratch, name: &str, args: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Command {
    let mut cmd = Command::new("bash");
    cmd.arg(format!("{ROOT}/scripts/{name}"))
        .args(args)
        .env("PATH", format!("{}:{}", s.root.join("tools").display(), std::env::var("PATH").unwrap()))
        .env("CALLS", s.root.join("calls"))
        .env_remove("APPLE_CERTIFICATE_P12")
        .env_remove("APPLE_CERTIFICATE_PASSWORD")
        .env_remove("TORCHO_CODESIGN_IDENTITY")
        .env_remove("TORCHO_LOCAL_SIGN_IDENTITY")
        .env_remove("HERDR_MAC_SIGN_IDENTITY")
        .current_dir(&s.root)
        .env("TMPDIR", &s.root);
    cmd
}

#[test]
fn mac_sign_uses_runtime_and_entitlements_even_for_ad_hoc_builds() {
    let s = Scratch::new();
    stub(&s, "codesign", "exit 0");
    stub(&s, "security", "exit 0");
    std::fs::create_dir_all(s.root.join("herdr-core/Contents/MacOS")).unwrap();
    let out = script(&s, "mac-sign", [s.root.join("herdr-core")]).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    let calls = std::fs::read_to_string(s.root.join("calls")).unwrap();
    assert!(calls.contains("--options runtime"), "{calls}");
    assert!(calls.contains("--entitlements ") && calls.contains("macos-entitlements.plist"), "{calls}");
    assert!(calls.contains("--identifier dev.herdr.core"), "{calls}");
    assert!(calls.contains("--verify --strict"), "{calls}");
    let lines: Vec<_> = calls.lines().filter(|line| line.starts_with("codesign --force")).collect();
    assert!(lines[0].ends_with("/Contents/MacOS/herdr-core"), "nested executable first: {calls}");
    assert!(lines[1].ends_with("/herdr-core"), "then bundle: {calls}");
}

#[test]
fn mac_sign_prefers_the_local_identity_when_no_p12_is_present() {
    let s = Scratch::new();
    stub(&s, "codesign", "exit 0");
    stub(&s, "security", "case $1 in find-identity) echo '1) ABCDEF \"Torcho Local Dev\"' ;; esac");
    std::fs::create_dir_all(s.root.join("herdr-core/Contents/MacOS")).unwrap();
    let out = script(&s, "mac-sign", [s.root.join("herdr-core")])
        .env("TORCHO_CODESIGN_IDENTITY", "Torcho Local Dev")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let calls = std::fs::read_to_string(s.root.join("calls")).unwrap();
    let signs: Vec<_> = calls.lines().filter(|line| line.starts_with("codesign --force")).collect();
    assert_eq!(signs.len(), 2, "{calls}");
    for sign in signs {
        assert!(sign.contains("--sign Torcho Local Dev"), "{sign}");
        assert!(sign.contains("--timestamp=none"), "{sign}");
        assert!(!sign.contains("--sign -"), "{sign}");
    }
}

#[test]
fn setup_codesign_cert_reuses_an_existing_identity_without_importing() {
    let s = Scratch::new();
    stub(
        &s,
        "security",
        "case $1 in default-keychain) echo '\"/tmp/login.keychain-db\"' ;; find-identity) echo '1) ABCDEF \"Torcho Local Dev\"' ;; esac",
    );
    let out = script(&s, "setup-codesign-cert.sh", Vec::<String>::new()).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("already exists"), "{out:?}");
    let calls = std::fs::read_to_string(s.root.join("calls")).unwrap_or_default();
    assert!(!calls.contains("security import"), "{calls}");
    assert!(!calls.contains("add-trusted-cert"), "{calls}");
}

#[cfg(target_os = "macos")]
#[test]
fn mac_sign_falls_back_to_adhoc_for_a_missing_local_identity_with_real_codesign() {
    let s = Scratch::new();
    let bin = s.root.join("herdr-core");
    std::fs::copy(common::test_bin(), &bin).unwrap();
    let out = Command::new("bash")
        .arg(format!("{ROOT}/scripts/mac-sign"))
        .arg(&bin)
        .env_remove("APPLE_CERTIFICATE_P12")
        .env_remove("APPLE_CERTIFICATE_PASSWORD")
        .env("TORCHO_CODESIGN_IDENTITY", "Torcho Local Dev Item63 Missing")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let info = Command::new("/usr/bin/codesign").args(["-dv", "--verbose=4"]).arg(&bin).output().unwrap();
    let text = String::from_utf8_lossy(&info.stderr);
    assert!(text.contains("Signature=adhoc"), "{text}");
    assert!(text.contains("Identifier=dev.herdr.core"), "{text}");
}

#[cfg(target_os = "macos")]
#[test]
fn local_torcho_signing_verifies_in_an_isolated_home() {
    let s = Scratch::new();
    let bin = s.root.join(".local/bin");
    std::fs::create_dir_all(&bin).unwrap();
    let torcho = bin.join("torcho.new");
    std::fs::copy(common::binary::torcho_test_bin(), &torcho).unwrap();
    let out = script(&s, "mac-sign", [&torcho, &PathBuf::from("dev.herdr.torcho")])
        .current_dir(&s.root)
        .env("HOME", &s.root)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let out = Command::new("/usr/bin/codesign").args(["--verify", "--strict"]).arg(&torcho).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    let out = Command::new("/usr/bin/codesign").arg("-dvv").arg(&torcho).output().unwrap();
    assert!(String::from_utf8_lossy(&out.stderr).lines().any(|line| line == "Identifier=dev.herdr.torcho"));
}

#[test]
fn release_archive_binaries_verify_independently() {
    let s = Scratch::new();
    let bin = s.root.join("herdr-core");
    let torcho = s.root.join("torcho");
    let app = s.root.join("Torcho Core.app");
    std::fs::copy(common::test_bin(), &bin).unwrap();
    std::fs::copy(common::binary::torcho_test_bin(), &torcho).unwrap();
    std::fs::set_permissions(&torcho, std::fs::Permissions::from_mode(0o755)).unwrap();
    if !cfg!(target_os = "macos") {
        // Model resource sealing: an executable copied out of a signed bundle
        // fails verification until signed again as a standalone target.
        stub(
            &s,
            "codesign",
            "for last; do :; done\ncase $1 in --force) if [ -d \"$last/Contents\" ]; then echo sealed > \"$last/Contents/MacOS/herdr-core\"; else echo standalone > \"$last\"; fi ;; --verify) if [ -f \"$last\" ]; then grep -q standalone \"$last\"; fi ;; esac",
        );
    }
    let archive = s.root.join("release.tar.gz");
    let id = PathBuf::from("dev.herdr.core.test");
    let torcho_id = PathBuf::from("dev.herdr.torcho.test");
    for (name, args) in [
        ("mac-bundle", vec![bin.clone(), app.clone(), id.clone()]),
        ("mac-sign", vec![app.clone(), id.clone()]),
        ("mac-sign", vec![bin, id]),
        ("mac-sign", vec![torcho.clone(), torcho_id]),
        ("package", vec![app, torcho, archive.clone()]),
    ] {
        let out = script(&s, name, args).output().unwrap();
        assert!(out.status.success(), "{name}: {out:?}");
    }
    let listing = Command::new("tar").arg("-tzf").arg(&archive).output().unwrap();
    let names = String::from_utf8(listing.stdout).unwrap();
    assert!(names.lines().any(|line| line == "torcho"), "archive carries torcho at the top level: {names}");
    let extracted = s.root.join("extracted");
    std::fs::create_dir(&extracted).unwrap();
    assert!(Command::new("tar").arg("-xzf").arg(archive).arg("-C").arg(&extracted).status().unwrap().success());
    let standalone = s.root.join("bare-herdr-core");
    std::fs::rename(extracted.join("herdr-core"), &standalone).unwrap();
    assert!(extracted.join("torcho").is_file(), "archive extracts torcho beside herdr-core");
    for path in [extracted.join("Torcho Core.app"), standalone, extracted.join("torcho")] {
        let out = Command::new("codesign")
            .args(["--verify", "--strict"])
            .arg(&path)
            .env("PATH", format!("{}:{}", s.root.join("tools").display(), std::env::var("PATH").unwrap()))
            .env("CALLS", s.root.join("calls"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{}: {out:?}", path.display());
    }
}

#[test]
fn release_workflow_packages_dual_binaries_and_guards_missing_signing_secrets() {
    let workflow = std::fs::read_to_string(format!("{ROOT}/.github/workflows/release.yml")).unwrap();
    assert!(workflow.contains("contents: write"), "publish job can write the GitHub Release");
    for (target, identifier) in [("Torcho Core.app", ""), ("herdr-core", ""), ("torcho", " dev.herdr.torcho")] {
        let call = format!("scripts/mac-sign 'target/${{{{ matrix.target }}}}/release/{target}'{identifier}");
        assert!(workflow.contains(&call), "workflow signs {target} with mac-sign: missing {call}");
    }
    assert!(workflow.contains("skipping Developer ID signing"), "missing Apple certificate secrets skip signing");
    assert!(workflow.contains("skipping notarization"), "missing notary secrets skip notarization");
    assert!(workflow.contains("scripts/package \"$bin\" \"$torcho\""), "Unix packaging carries both binaries");
    assert!(workflow.contains("torcho.exe"), "Windows packaging carries torcho.exe");
    assert!(workflow.contains("gh release upload"), "publish uploads to GitHub Releases");
    for forbidden in [
        "ogulcancelik",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "CLOUDFLARE_ACCOUNT_ID",
        "AZURE_SIGNING_PROFILE",
        "environment: release",
    ] {
        assert!(!workflow.contains(forbidden), "workflow no longer carries {forbidden}");
    }
}

#[test]
fn production_signing_covers_both_release_targets() {
    for bundle in [false, true] {
        let s = Scratch::new();
        if bundle {
            std::fs::create_dir_all(s.root.join("herdr-core/Contents/MacOS")).unwrap();
        } else {
            std::fs::write(s.root.join("herdr-core"), "standalone").unwrap();
        }
        stub(&s, "codesign", "exit 0");
        stub(
            &s,
            "security",
            "case $1 in list-keychains) if [ $# = 3 ]; then echo '\"/test/login.keychain-db\"'; fi ;; find-identity) echo '1) ABCDEF \"Developer ID Application: Test\"' ;; esac",
        );
        let out = script(&s, "mac-sign", [s.root.join("herdr-core")])
            .env("APPLE_CERTIFICATE_P12", "dGVzdA==")
            .env("APPLE_CERTIFICATE_PASSWORD", "test-password")
            .env("TORCHO_CODESIGN_IDENTITY", "Torcho Local Dev")
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let calls = std::fs::read_to_string(s.root.join("calls")).unwrap();
        let signs: Vec<_> = calls.lines().filter(|line| line.starts_with("codesign --force")).collect();
        assert_eq!(signs.len(), if bundle { 2 } else { 1 }, "{calls}");
        for sign in signs {
            for option in
                ["--timestamp", "--options runtime", "--entitlements", "--identifier dev.herdr.core", "--sign ABCDEF"]
            {
                assert!(sign.contains(option), "{sign}");
            }
            assert!(!sign.contains("Torcho Local Dev"), "P12 path must win over local identity: {sign}");
        }
        assert!(calls.contains("codesign --verify --strict"), "{calls}");
        assert!(calls.contains("security delete-keychain"), "{calls}");
    }
}

#[test]
fn advertised_personal_information_has_runtime_entitlements() {
    let entitlements = std::fs::read_to_string(format!("{ROOT}/distribution/macos-entitlements.plist")).unwrap();
    for key in ["addressbook", "calendars", "photos-library"] {
        assert!(entitlements.contains(&format!("com.apple.security.personal-information.{key}</key><true/>")));
    }
}

#[test]
fn notarization_requires_acceptance_before_gatekeeper_assessment() {
    for (accepted, bundle) in [(true, true), (false, true), (true, false), (false, false)] {
        let s = Scratch::new();
        if bundle {
            std::fs::create_dir_all(s.root.join("herdr-core/Contents")).unwrap();
        } else {
            std::fs::write(s.root.join("herdr-core"), "standalone").unwrap();
        }
        stub(&s, "codesign", "case $* in *-dvv*) echo 'Authority=Developer ID Application: Test' >&2 ;; esac");
        stub(&s, "ditto", "exit 0");
        stub(&s, "spctl", "exit 0");
        stub(
            &s,
            "xcrun",
            "case $2 in submit) printf '{\"id\":\"test-id\",\"status\":\"%s\"}\\n' \"$NOTARY_STATUS\" ;; log) for last; do :; done; echo '{}' > \"$last\" ;; esac",
        );
        let out = script(&s, "mac-notarize", [s.root.join("herdr-core")])
            .env("APPLE_API_KEY", "test-private-key")
            .env("APPLE_API_KEY_ID", "test-key-id")
            .env("APPLE_API_ISSUER", "test-issuer")
            .env("NOTARY_STATUS", if accepted { "Accepted" } else { "Invalid" })
            .output()
            .unwrap();
        assert_eq!(out.status.success(), accepted, "{out:?}");
        let calls = std::fs::read_to_string(s.root.join("calls")).unwrap();
        assert!(calls.contains("notarytool submit") && calls.contains("--wait"), "{calls}");
        assert_eq!(calls.contains("spctl --assess --type execute"), accepted && bundle, "{calls}");
        assert_eq!(
            calls.contains("spctl --assess --type open --context context:primary-signature"),
            accepted && !bundle,
            "{calls}"
        );
        assert_eq!(calls.contains("stapler staple"), accepted && bundle, "{calls}");
        assert_eq!(calls.contains("stapler validate"), accepted && bundle, "{calls}");
        assert_eq!(calls.contains("notarytool log test-id"), !accepted, "{calls}");
    }
}

#[test]
fn gatekeeper_assessment_waits_for_a_fresh_ticket() {
    for (passes_on, success) in [(3, true), (99, false)] {
        let s = Scratch::new();
        std::fs::write(s.root.join("herdr-core"), "standalone").unwrap();
        stub(&s, "codesign", "case $* in *-dvv*) echo 'Authority=Developer ID Application: Test' >&2 ;; esac");
        stub(&s, "ditto", "exit 0");
        stub(&s, "sleep", "exit 0");
        stub(&s, "spctl", &format!("[ \"$(grep -c '^spctl' \"$CALLS\")\" -ge {passes_on} ]"));
        stub(&s, "xcrun", "printf '{\"id\":\"test-id\",\"status\":\"Accepted\"}\\n'");
        let out = script(&s, "mac-notarize", [s.root.join("herdr-core")])
            .env("APPLE_API_KEY", "test-private-key")
            .env("APPLE_API_KEY_ID", "test-key-id")
            .env("APPLE_API_ISSUER", "test-issuer")
            .output()
            .unwrap();
        assert_eq!(out.status.success(), success, "{out:?}");
        let calls = std::fs::read_to_string(s.root.join("calls")).unwrap();
        assert_eq!(calls.lines().filter(|l| l.starts_with("spctl")).count(), if success { 3 } else { 40 }, "{calls}");
    }
}
