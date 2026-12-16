use super::*;
use crate::orchestration::roles::WorkRole;

#[test]
fn window_values_parse_and_invalid_values_are_refused() {
    assert_eq!(Window::parse(None).expect("default"), Window::Auto);
    assert_eq!(Window::parse(Some("auto")).expect("auto"), Window::Auto);
    assert_eq!(Window::parse(Some("tab")).expect("tab"), Window::Tab);
    assert_eq!(Window::parse(Some("none")).expect("none"), Window::Hidden);
    let err = Window::parse(Some("observe")).expect_err("old panel value is not a window value");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("auto, tab, or none"), "{}", err.message);
}

#[test]
fn long_lived_roles_default_to_the_calling_space() {
    for role in [WorkRole::Planner, WorkRole::Architect, WorkRole::Coordinator] {
        assert_eq!(
            desktop_space(Window::Auto, role, Some("t1"), Some("sp-parent")).expect("visible"),
            Some("sp-parent".to_string()),
            "{role:?}"
        );
    }
    for role in [
        WorkRole::Executor,
        WorkRole::Reviewer,
        WorkRole::Explorer,
        WorkRole::Tester,
        WorkRole::Writer,
        WorkRole::Researcher,
        WorkRole::Worker,
    ] {
        assert_eq!(
            desktop_space(Window::Auto, role, Some("t1"), Some("sp-parent")).expect("headless"),
            None,
            "{role:?}"
        );
    }
}

#[test]
fn explicit_window_overrides_the_role_default() {
    assert_eq!(
        desktop_space(Window::Tab, WorkRole::Worker, Some("t1"), Some("sp-parent")).expect("visible"),
        Some("sp-parent".to_string())
    );
    assert_eq!(desktop_space(Window::Hidden, WorkRole::Planner, Some("t1"), Some("sp-parent")).expect("hidden"), None);
}

#[test]
fn a_missing_calling_space_keeps_auto_headless_and_refuses_explicit_tab() {
    for role in [WorkRole::Planner, WorkRole::Worker] {
        assert_eq!(desktop_space(Window::Auto, role, Some("t1"), None).expect("headless"), None);
        assert_eq!(desktop_space(Window::Auto, role, None, None).expect("headless"), None);
    }
    let err = desktop_space(Window::Tab, WorkRole::Worker, Some("t1"), None).expect_err("no desktop space");
    assert_eq!(err.kind, KIND_DESKTOP_SPACE);
    assert!(err.message.contains("t1") && err.message.contains(SPACE_LABEL), "{}", err.message);
    let err = desktop_space(Window::Tab, WorkRole::Planner, None, None).expect_err("no calling terminal");
    assert_eq!(err.kind, KIND_DESKTOP_SPACE);
    assert!(err.message.contains("no calling terminal"), "{}", err.message);
}

#[test]
fn an_empty_calling_space_counts_as_missing() {
    assert_eq!(desktop_space(Window::Auto, WorkRole::Planner, Some("t1"), Some("")).expect("headless"), None);
    let err = desktop_space(Window::Tab, WorkRole::Worker, Some("t1"), Some("")).expect_err("empty space");
    assert_eq!(err.kind, KIND_DESKTOP_SPACE);
}
