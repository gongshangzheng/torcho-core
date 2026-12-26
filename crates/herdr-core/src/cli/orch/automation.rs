use super::{Out, Paths, RpcError};
use clap::Subcommand;

#[derive(Subcommand)]
pub(super) enum AutomationCmd {
    /// Register a checkout whose automations the daemon tick visits.
    Register {
        #[arg(long)]
        checkout: String,
    },
    /// List automations under an explicit checkout root.
    List {
        #[arg(long)]
        checkout: String,
    },
    /// Show one automation under an explicit checkout root.
    Show {
        #[arg(long)]
        checkout: String,
        id: String,
    },
    /// Run one cron/event tick now, or visit every registered checkout.
    Tick {
        #[arg(long)]
        checkout: Option<String>,
    },
    /// Emit one event for automations under an explicit checkout root.
    Emit {
        #[arg(long)]
        checkout: String,
        event: String,
        #[arg(long)]
        payload: Option<String>,
    },
}

pub(super) fn run(paths: &Paths, action: AutomationCmd) -> Result<Out, RpcError> {
    let result = match action {
        AutomationCmd::Register { checkout } => crate::orchestration::automation::register(paths, &checkout)?,
        AutomationCmd::List { checkout } => crate::orchestration::automation::list(paths, &checkout)?,
        AutomationCmd::Show { checkout, id } => crate::orchestration::automation::show(paths, &checkout, &id)?,
        AutomationCmd::Tick { checkout } => crate::orchestration::automation::tick(paths, checkout.as_deref())?,
        AutomationCmd::Emit {
            checkout,
            event,
            payload,
        } => crate::orchestration::automation::emit(paths, &checkout, &event, payload.as_deref())?,
    };
    Ok(Out {
        human: serde_json::to_string_pretty(&result).unwrap_or_default(),
        json: result,
    })
}
