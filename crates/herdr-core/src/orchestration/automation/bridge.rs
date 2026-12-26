use super::{AUTOMATION_BRIDGE, KIND_INVALID, KIND_UNAVAILABLE, NODE_BIN, OUTPUT_LIMIT_BYTES, err};
use crate::rpc::RpcError;
use serde::Deserialize;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Deserialize)]
struct BridgeErrorEnvelope {
    error: BridgeErrorBody,
}

#[derive(Deserialize)]
struct BridgeErrorBody {
    kind: String,
    message: String,
}

pub(super) fn read_limited(reader: impl Read + Send + 'static) -> std::thread::JoinHandle<std::io::Result<Vec<u8>>> {
    std::thread::spawn(move || {
        let mut body = Vec::new();
        reader.take(OUTPUT_LIMIT_BYTES as u64 + 1).read_to_end(&mut body)?;
        Ok(body)
    })
}

pub(super) fn join_output(
    handle: Option<std::thread::JoinHandle<std::io::Result<Vec<u8>>>>,
    label: &str,
) -> Result<Vec<u8>, RpcError> {
    let Some(handle) = handle else {
        return Err(err(KIND_INVALID, format!("{label} pipe was not captured"), "inspect the subprocess setup"));
    };
    handle
        .join()
        .map_err(|_| err(KIND_INVALID, format!("{label} reader thread panicked"), "inspect the subprocess output"))?
        .map_err(|e| err(KIND_INVALID, format!("cannot read {label}: {e}"), "inspect the subprocess output"))
}

fn find_tspec() -> Result<PathBuf, RpcError> {
    let tspec_bin = crate::orchestration::graph::TSPEC_BIN;
    let extensions: Vec<String> = if cfg!(windows) {
        std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".EXE;.CMD;.BAT;.COM".into())
            .split(';')
            .map(str::to_string)
            .collect()
    } else {
        vec![String::new()]
    };
    let path_var = std::env::var_os("PATH").ok_or_else(|| {
        err(KIND_UNAVAILABLE, "PATH is not set; cannot locate tspec".into(), "install tspec and put it on PATH")
    })?;
    for directory in std::env::split_paths(&path_var) {
        for extension in &extensions {
            let candidate = directory.join(format!("{tspec_bin}{extension}"));
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Err(err(KIND_UNAVAILABLE, "tspec was not found on PATH".into(), "install tspec and put it on PATH"))
}

fn tspec_package() -> Result<(String, String), RpcError> {
    let executable = find_tspec()?;
    let real = std::fs::canonicalize(&executable).map_err(|e| {
        err(
            KIND_UNAVAILABLE,
            format!("cannot canonicalize tspec executable {}: {e}", executable.display()),
            "reinstall tspec and ensure its symlink target exists",
        )
    })?;
    let root = real.parent().and_then(Path::parent).ok_or_else(|| {
        err(
            KIND_UNAVAILABLE,
            format!("cannot resolve tspec root from {}", executable.display()),
            "install tspec with dist/core/automation.js",
        )
    })?;
    let module = root.join("dist/core/automation.js");
    if !module.is_file() {
        return Err(err(
            KIND_UNAVAILABLE,
            format!("tspec at {} does not expose the automation module {}", executable.display(), module.display()),
            "install a tspec build with dist/core/automation.js",
        ));
    }
    let package_json = root.join("package.json");
    let bytes = std::fs::read(&package_json).map_err(|e| {
        err(
            KIND_UNAVAILABLE,
            format!("cannot read tspec package manifest {}: {e}", package_json.display()),
            "install a complete tspec package",
        )
    })?;
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
        err(
            KIND_UNAVAILABLE,
            format!("cannot parse tspec package manifest {}: {e}", package_json.display()),
            "install a complete tspec package",
        )
    })?;
    let version =
        manifest["version"].as_str().map(str::trim).filter(|value| !value.is_empty()).map(str::to_string).ok_or_else(
            || {
                err(
                    KIND_UNAVAILABLE,
                    format!("tspec package manifest {} has no non-empty version", package_json.display()),
                    "install a complete tspec package",
                )
            },
        )?;
    Ok((module.to_string_lossy().into_owned(), version))
}

fn bridge_error_from_stderr(stderr: &str) -> RpcError {
    if let Ok(parsed) = serde_json::from_str::<BridgeErrorEnvelope>(stderr.trim()) {
        let kind = if parsed.error.kind == KIND_UNAVAILABLE { KIND_UNAVAILABLE } else { KIND_INVALID };
        return err(
            kind,
            format!("automation bridge failed: {}", parsed.error.message),
            "fix the automation definition or tspec installation",
        );
    }
    err(
        KIND_INVALID,
        format!("automation bridge failed: {}", stderr.trim()),
        "fix the automation definition or tspec installation",
    )
}

pub(super) fn bridge_with_timeout(
    module: &str,
    version: &str,
    checkout: &Path,
    action: &str,
    auto_id: Option<&str>,
    timeout: Duration,
) -> Result<serde_json::Value, RpcError> {
    let mut command = Command::new(NODE_BIN);
    command.args(["--input-type=module", "-e", AUTOMATION_BRIDGE, "--", module, action]);
    command.arg(checkout);
    if let Some(auto_id) = auto_id {
        command.arg(auto_id);
    }
    command
        .current_dir(checkout)
        .env("TSPEC_AUTOMATION_VERSION", version)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().map_err(|e| {
        err(KIND_UNAVAILABLE, format!("cannot run the automation bridge: {e}"), "check node and tspec installation")
    })?;
    let stdout = child.stdout.take().map(read_limited);
    let stderr = child.stderr.take().map(read_limited);
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if started.elapsed() >= timeout => {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(thread) = stdout {
                    let _ = thread.join();
                }
                if let Some(thread) = stderr {
                    let _ = thread.join();
                }
                return Err(err(
                    KIND_UNAVAILABLE,
                    format!("automation bridge timed out after {}s", timeout.as_secs()),
                    "check tspec and the automation directory",
                ));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err(
                    KIND_UNAVAILABLE,
                    format!("cannot wait for automation bridge: {e}"),
                    "check node and tspec installation",
                ));
            }
        }
    };
    let stdout = join_output(stdout, "automation bridge stdout")?;
    let stderr = join_output(stderr, "automation bridge stderr")?;
    if !status.success() {
        return Err(bridge_error_from_stderr(&String::from_utf8_lossy(&stderr)));
    }
    serde_json::from_slice(&stdout).map_err(|e| {
        err(
            KIND_INVALID,
            format!("automation bridge returned invalid JSON: {e}"),
            "inspect the tspec automation module",
        )
    })
}

pub(super) fn bridge(checkout: &Path, action: &str, auto_id: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let (module, version) = tspec_package()?;
    bridge_with_timeout(&module, &version, checkout, action, auto_id, Duration::from_secs(super::BRIDGE_TIMEOUT_SECS))
}
