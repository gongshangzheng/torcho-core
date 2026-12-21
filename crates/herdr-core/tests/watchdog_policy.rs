mod common;

use common::watchdog_limit_secs;

#[test]
fn env_override_accepts_positive_seconds() {
    assert_eq!(watchdog_limit_secs(Some("1"), None), Ok(1));
    assert_eq!(watchdog_limit_secs(Some("300"), Some("distribution")), Ok(300));
}

#[test]
fn env_override_rejects_invalid_values() {
    for raw in ["", "abc", "0", "-5", "1.5"] {
        assert!(watchdog_limit_secs(Some(raw), Some("distribution")).is_err(), "{raw:?}");
    }
}

#[test]
fn distribution_defaults_to_300() {
    for name in [
        "distribution",
        "distribution-0123456789abcdef",
        "distribution.exe",
        "distribution-0123456789abcdef.exe",
    ] {
        assert_eq!(watchdog_limit_secs(None, Some(name)), Ok(300), "{name}");
    }
}

#[test]
fn other_targets_default_to_120() {
    for name in [
        "m0",
        "m0-0123456789abcdef",
        "m0.exe",
        "distribution-x",
        "distribution-0123456789abcde",
    ] {
        assert_eq!(watchdog_limit_secs(None, Some(name)), Ok(120), "{name}");
    }
    assert_eq!(watchdog_limit_secs(None, None), Ok(120));
}
