//! `torcho file read/write --worktree <handle> <path>`: Worktree-confined
//! file operations routed through `worktree.file_read` / `worktree.file_write`.

use super::{Out, call, to, with_session_auth};
use crate::api::{WorktreeFileReadParams, WorktreeFileWriteParams};
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::Subcommand;

#[derive(Subcommand)]
pub(super) enum WorktreeFileCmd {
    /// Read a working file (or line slice) inside a bound Worktree.
    Read(WorktreeFileReadParams),
    /// Write stdin bytes to a working file inside a bound Worktree.
    Write(WorktreeFileWriteParams),
}

pub(super) fn run_file(paths: &Paths, action: WorktreeFileCmd) -> Result<Option<Out>, RpcError> {
    Ok(Some(match action {
        WorktreeFileCmd::Read(p) => {
            let r = call(paths, "worktree.file_read", with_session_auth(paths, to(&p)))?;
            let text = r["text"].as_str().unwrap_or_default().to_string();
            Out { json: r, human: text }
        }
        WorktreeFileCmd::Write(mut p) => {
            p.data = crate::put::encode(&crate::cli::file::piped(crate::files::MAX_BYTES)?);
            let r = call(paths, "worktree.file_write", with_session_auth(paths, to(&p)))?;
            let human = format!("wrote {} ({} bytes)", r["path"].as_str().unwrap_or_default(), r["bytes"]);
            Out { json: r, human }
        }
    }))
}
