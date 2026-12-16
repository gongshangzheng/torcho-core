//! The caller-facing Herdr Desktop window choice and its terminal label.

use crate::orchestration::roles::WorkRole;
use crate::orchestration::run::policy;
use crate::rpc::RpcError;
use crate::runtime::Core;

pub(super) const KIND_DESKTOP_SPACE: &str = "desktop_space_unavailable";
pub(super) const SPACE_LABEL: &str = "herdr.space";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Window {
    Auto,
    Tab,
    Hidden,
}

impl Window {
    pub(super) fn parse(value: Option<&str>) -> Result<Self, RpcError> {
        match value {
            None | Some("auto") => Ok(Self::Auto),
            Some("tab") => Ok(Self::Tab),
            Some("none") => Ok(Self::Hidden),
            Some(other) => Err(RpcError::invalid_params(format!("window {other:?} is not auto, tab, or none"))),
        }
    }

    fn visible(self, work_role: WorkRole) -> bool {
        match self {
            Self::Auto => policy::is_long_lived(Some(work_role.name())),
            Self::Tab => true,
            Self::Hidden => false,
        }
    }
}

pub(super) fn caller_space(core: &Core, caller: Option<&str>) -> Option<String> {
    let caller = caller?;
    let local = crate::addr::local(caller, &core.info.id, &core.info.name).ok()?;
    let st = core.lock();
    let id = st.reg.resolve(local).ok()?;
    st.reg
        .terminals
        .get(&id)
        .and_then(|terminal| terminal.labels.get(SPACE_LABEL))
        .filter(|space| !space.is_empty())
        .cloned()
}

pub(super) fn desktop_space(
    window: Window,
    work_role: WorkRole,
    caller: Option<&str>,
    space: Option<&str>,
) -> Result<Option<String>, RpcError> {
    if !window.visible(work_role) {
        return Ok(None);
    }
    if let Some(space) = space.filter(|space| !space.is_empty()) {
        return Ok(Some(space.to_string()));
    }
    if window == Window::Tab {
        let who = match caller {
            Some(caller) => format!("calling terminal {caller}"),
            None => "the delegate call has no calling terminal".to_string(),
        };
        return Err(RpcError::new(
            KIND_DESKTOP_SPACE,
            format!("--window tab needs the calling terminal's {SPACE_LABEL} label; {who} has none"),
            "run from a Herdr Desktop pane, pass --window none, or omit --window",
        ));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
