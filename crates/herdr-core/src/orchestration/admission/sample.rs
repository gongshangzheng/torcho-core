//! The resource probe: what a host can offer a new worker, read with no lock
//! held. A sample that cannot be taken is a typed refusal, never a default of
//! capacity, and a stale sample is refused rather than reused.

use crate::rpc::RpcError;
use base64::Engine as _;
use std::time::Duration;

pub const KIND_SAMPLE: &str = "resource_sample_unavailable";

/// Memory admission never spends on workers.
pub const SAFETY_FLOOR_BYTES: u64 = 2 << 30;
/// Memory reserved for each additional concurrent worker.
pub const WORKER_RESERVE_BYTES: u64 = 1 << 30;
/// Percent of total CPU admission keeps free before adding workers.
pub const CPU_SAFETY_FLOOR_PERCENT: u32 = 10;
/// CPU reserved for each additional concurrent worker, in millicores (one core).
pub const WORKER_CPU_MILLICORES: u64 = 1_000;
/// One probe's deadline, local or remote.
pub const SAMPLE_TIMEOUT_MS: u64 = 2_000;
/// A sample older than this is not evidence of anything and refuses growth.
pub const SAMPLE_MAX_AGE_MS: u64 = 30_000;

/// The probe, in the one text form the local and the remote path both parse:
/// one `key value` line per fact. It answers on a Linux machine from /proc and
/// on a macOS machine from `sysctl`, `memory_pressure`, and aggregate process
/// CPU from `ps`. Loads are recorded for observation only.
pub const PROBE: &str = concat!(
    "if [ -r /proc/meminfo ]; then ",
    "set -- $(cut -d' ' -f1,2 /proc/loadavg); cpus=$(nproc); ",
    "available=$(( $(awk '/MemAvailable/{print $2}' /proc/meminfo) * 1024 )); ",
    "read -r _ u1 n1 s1 i1 w1 q1 r1 t1 _ < /proc/stat; sleep 0.2; ",
    "read -r _ u2 n2 s2 i2 w2 q2 r2 t2 _ < /proc/stat; ",
    "dtotal=$(( (u2+n2+s2+i2+w2+q2+r2+t2) - (u1+n1+s1+i1+w1+q1+r1+t1) )); ",
    "didle=$(( i2 - i1 )); ",
    "if [ \"$dtotal\" -le 0 ]; then echo '/proc/stat: no CPU time elapsed' >&2; exit 1; fi; ",
    "cpu_free=$(( didle * 100 / dtotal )); ",
    "else ",
    "pressure=$(memory_pressure -Q) || pressure=; ",
    "percentage=$(printf '%s\\n' \"$pressure\" | awk '/^System-wide memory free percentage:/ {",
    "if (sub(/%$/, \"\", $NF) && $NF ~ /^[0-9]+$/ && $NF + 0 <= 100) printf \"%d\\n\", $NF; exit}'); ",
    "if [ -z \"$percentage\" ]; then echo 'memory_pressure -Q: invalid free percentage' >&2; exit 1; fi; ",
    "total=$(sysctl -n hw.memsize) || total=; total=${total#\"${total%%[!0]*}\"}; ",
    "case $total in ''|*[!0-9]*) echo 'sysctl hw.memsize: invalid memory total' >&2; exit 1;; esac; ",
    "available=$(( total * percentage / 100 )); ",
    "set -- $(sysctl -n vm.loadavg | tr -d '{}' | awk '{print $1, $2}'); cpus=$(sysctl -n hw.ncpu); ",
    "used=$(LC_ALL=C ps -A -o %cpu= | awk '{s+=$1} END {print s}'); ",
    "case $used in ''|*[!0-9.]*) echo 'ps: invalid CPU usage' >&2; exit 1;; esac; ",
    "cpu_free=$(awk -v used=\"$used\" -v cpus=\"$cpus\" 'BEGIN {v = 100 - used / cpus; ",
    "if (v < 0) v = 0; if (v > 100) v = 100; printf \"%d\\n\", int(v + 0.5)}'); ",
    "case $cpu_free in ''|*[!0-9]*) echo 'cpu_free: invalid percentage' >&2; exit 1;; esac; ",
    "fi; printf 'load1 %s\\nload5 %s\\ncpus %s\\navailable %s\\ncpu_free %s\\n' \"$1\" \"$2\" \"$cpus\" \"$available\" \"$cpu_free\""
);

/// One sample. `host` is absent on the daemon's own host.
#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub host: Option<String>,
    pub load1: f64,
    pub load5: f64,
    pub cpus: u32,
    pub available_bytes: u64,
    /// Free CPU percentage of the host, 0 to 100.
    pub cpu_free_percent: u8,
    /// Live terminals bound to non-terminal runs, on the daemon's own host only.
    pub live_run_terminals: Option<u32>,
    pub sampled_ms: u64,
}

impl Sample {
    pub fn age_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.sampled_ms)
    }
}

pub fn parse(text: &str) -> Result<(f64, f64, u32, u64, u8), String> {
    let (mut load1, mut load5, mut cpus, mut available, mut cpu_free) = (None, None, None, None, None);
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else { continue };
        let value = parts.next().unwrap_or_default();
        match key {
            "load1" | "load5" => {
                let load = value.parse::<f64>().map_err(|e| format!("{key} {value:?}: {e}"))?;
                if !load.is_finite() {
                    return Err(format!("{key} {value:?}: expected a finite load"));
                }
                if key == "load1" {
                    load1 = Some(load);
                } else {
                    load5 = Some(load);
                }
            }
            "cpus" => cpus = Some(value.parse::<u32>().map_err(|e| format!("cpus {value:?}: {e}"))?),
            "available" => available = Some(value.parse::<u64>().map_err(|e| format!("available {value:?}: {e}"))?),
            "cpu_free" => {
                let percent = value.parse::<u8>().map_err(|e| format!("cpu_free {value:?}: {e}"))?;
                if percent > 100 {
                    return Err(format!("cpu_free {value:?}: expected 0 to 100"));
                }
                cpu_free = Some(percent);
            }
            _ => continue,
        }
    }
    let mut missing = Vec::new();
    if load1.is_none() {
        missing.push("load1");
    }
    if load5.is_none() {
        missing.push("load5");
    }
    if cpus.is_none() {
        missing.push("cpus");
    }
    if available.is_none() {
        missing.push("available");
    }
    if cpu_free.is_none() {
        missing.push("cpu_free");
    }
    if !missing.is_empty() {
        return Err(format!("the probe answered no {}", missing.join(", ")));
    }
    match (load1, load5, cpus, available, cpu_free) {
        (Some(load1), Some(load5), Some(cpus), Some(available), Some(cpu_free)) if cpus > 0 => {
            Ok((load1, load5, cpus, available, cpu_free))
        }
        (_, _, Some(_), Some(_), Some(_)) => Err("the probe answered a CPU count of zero".to_string()),
        _ => Err("the probe answered neither a load nor a memory figure".to_string()),
    }
}

/// The daemon's own host. The probe runs before any lock is taken.
pub fn local(live_run_terminals: u32, now_ms: u64) -> Result<Sample, RpcError> {
    let text = platform::probe()?;
    sample_from_probe_text(&text, live_run_terminals, now_ms)
}

/// Async local host probe with bounded subprocess concurrency and explicit
/// timeout (`SAMPLE_TIMEOUT_MS`). Never blocks the single-threaded runtime.
pub async fn local_async(live_run_terminals: u32, now_ms: u64) -> Result<Sample, RpcError> {
    let text = platform::probe_async(Duration::from_millis(SAMPLE_TIMEOUT_MS)).await?;
    sample_from_probe_text(&text, live_run_terminals, now_ms)
}

fn sample_from_probe_text(text: &str, live_run_terminals: u32, now_ms: u64) -> Result<Sample, RpcError> {
    let (load1, load5, cpus, available_bytes, cpu_free_percent) = parse(text)
        .map_err(|e| unavailable(&format!("this host's probe ({}) answered unusably: {e}", platform::NAME)))?;
    Ok(Sample {
        host: None,
        load1,
        load5,
        cpus,
        available_bytes,
        cpu_free_percent,
        live_run_terminals: Some(live_run_terminals),
        sampled_ms: now_ms,
    })
}

/// What `machine.exec` answers. Declared here rather than reused from
/// `api::types` because that module is private to `api`, and the orchestration
/// layer does not reach into the method table's types.
#[derive(serde::Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Exec {
    #[serde(default)]
    pub code: Option<i32>,
    #[serde(default)]
    pub stdout: String,
    #[serde(default)]
    pub stderr: String,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default)]
    pub ms: u64,
}

/// Another machine, sampled there through its line. The caller clones the line
/// out under the state lock and awaits this call with the lock released.
pub async fn remote(line: &crate::remote::Line, machine: &str, now_ms: u64) -> Result<Sample, RpcError> {
    let params = serde_json::json!({"line": PROBE, "timeout": SAMPLE_TIMEOUT_MS as f64 / 1000.0});
    let reply = line.call(machine, "machine.exec", params, Duration::from_millis(SAMPLE_TIMEOUT_MS)).await?;
    let result: Exec = serde_json::from_value(reply)
        .map_err(|e| unavailable(&format!("{machine} answered a sample that cannot be read: {e}")))?;
    from_exec(machine, &result, now_ms)
}

/// A machine's `machine.exec` result into a sample: a timeout, a non-zero exit,
/// or output that does not parse is a refusal naming what the machine said.
pub fn from_exec(machine: &str, result: &Exec, now_ms: u64) -> Result<Sample, RpcError> {
    let decode = |text: &str| match base64::engine::general_purpose::STANDARD.decode(text.trim()) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    };
    let stdout = decode(&result.stdout);
    let stderr = decode(&result.stderr);
    if result.timed_out {
        return Err(unavailable(&format!("the probe on {machine} ran out of time after {} ms", result.ms)));
    }
    if result.code != Some(0) {
        return Err(unavailable(&format!(
            "the probe on {machine} failed with {}: {}",
            result.code.map_or_else(|| "no exit status".into(), |code| format!("exit status {code}")),
            if stderr.trim().is_empty() { "(no stderr)" } else { stderr.trim() }
        )));
    }
    let (load1, load5, cpus, available_bytes, cpu_free_percent) = parse(&stdout)
        .map_err(|e| unavailable(&format!("the probe on {machine} answered {stdout:?}, unusably: {e}")))?;
    Ok(Sample {
        host: Some(machine.to_string()),
        load1,
        load5,
        cpus,
        available_bytes,
        cpu_free_percent,
        live_run_terminals: None,
        sampled_ms: now_ms,
    })
}

/// Whether a sample is fresh enough to decide on. Stale is a refusal with its
/// age, never a quiet reuse.
pub fn fresh(sample: &Sample, now_ms: u64) -> Result<(), RpcError> {
    let age = sample.age_ms(now_ms);
    if age > SAMPLE_MAX_AGE_MS {
        return Err(unavailable(&format!(
            "the sample of {} is {age} ms old, past the {SAMPLE_MAX_AGE_MS} ms a decision may use",
            sample.host.as_deref().unwrap_or("this host")
        )));
    }
    Ok(())
}

pub(crate) fn unavailable(message: &str) -> RpcError {
    RpcError::new(
        KIND_SAMPLE,
        message,
        "no admission is decided for that host in this pass; retry when the sample can be taken",
    )
}

/// The local probe runs the same shell line the remote one runs, so both paths
/// share one parser and one failure vocabulary. It lives here rather than in
/// `platform/` because this child may not touch an upstream line, the same
/// exception child 1's occupancy scanner records: the first change that needs a
/// second platform primitive moves both behind one interface.
#[cfg(unix)]
mod platform {
    use crate::rpc::RpcError;
    pub const NAME: &str = std::env::consts::OS;

    pub fn probe() -> Result<String, RpcError> {
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(super::PROBE)
            .output()
            .map_err(|e| super::unavailable(&format!("cannot run the probe with `sh`: {e}")))?;
        if !out.status.success() {
            return Err(super::unavailable(&format!(
                "the probe on this host failed with {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    pub async fn probe_async(timeout: std::time::Duration) -> Result<String, RpcError> {
        let _permit = crate::orchestration::subprocess_permit().await;
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-c").arg(super::PROBE).kill_on_drop(true);
        let out = tokio::time::timeout(timeout, cmd.output())
            .await
            .map_err(|_| {
                super::unavailable(&format!("the probe on this host timed out after {} ms", timeout.as_millis()))
            })?
            .map_err(|e| super::unavailable(&format!("cannot run the probe with `sh`: {e}")))?;
        if !out.status.success() {
            return Err(super::unavailable(&format!(
                "the probe on this host failed with {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

#[cfg(not(unix))]
mod platform {
    use crate::rpc::RpcError;
    pub const NAME: &str = std::env::consts::OS;

    pub fn probe() -> Result<String, RpcError> {
        Err(super::unavailable(&format!(
            "no memory probe on {NAME} in this change; it needs GlobalMemoryStatusEx and a manifest feature"
        )))
    }

    pub async fn probe_async(_timeout: std::time::Duration) -> Result<String, RpcError> {
        probe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exec(stdout: &str, code: Option<i32>, stderr: &str) -> Exec {
        let encode = |text: &str| base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
        Exec { code, stdout: encode(stdout), stderr: encode(stderr), timed_out: false, ms: 12 }
    }

    #[test]
    fn sample_parses_the_probe() {
        let text = "load5 3.25\nload1 5.78\ncpus 10\navailable 4141875200\ncpu_free 42\nnote ignored\n";
        assert_eq!(parse(text), Ok((5.78, 3.25, 10, 4_141_875_200, 42)));
    }

    #[test]
    fn an_unusable_probe_is_a_failure_not_a_zero() {
        let empty = parse("").expect_err("nothing printed is not a sample");
        assert!(empty.contains("no load1, load5, cpus, available, cpu_free"), "{empty}");
        let partial = parse("load1 1.0\n").expect_err("four facts are missing");
        assert!(
            partial.contains("load5")
                && partial.contains("cpus")
                && partial.contains("available")
                && partial.contains("cpu_free"),
            "{partial}"
        );
        let junk =
            parse("load1 soon\nload5 1.0\ncpus 4\navailable 8\ncpu_free 50\n").expect_err("a word is not a number");
        assert!(junk.contains("load1"), "{junk}");
        for reading in ["load5 soon", "load5", "load5 inf", "load1 NaN"] {
            let unusable = parse(&format!("load1 1.0\ncpus 4\navailable 8\ncpu_free 50\n{reading}\n"))
                .expect_err("a present load reading must be finite");
            assert!(unusable.contains(&reading[..5]), "{unusable}");
        }
        for reading in ["cpu_free soon", "cpu_free 101", "cpu_free"] {
            let unusable = parse(&format!("load1 1.0\nload5 1.0\ncpus 4\navailable 8\n{reading}\n"))
                .expect_err("cpu_free must be a percentage from zero to 100");
            assert!(unusable.contains("cpu_free"), "{unusable}");
        }
        let zero =
            parse("load1 1.0\nload5 1.0\ncpus 0\navailable 8\ncpu_free 50\n").expect_err("zero CPUs is not an answer");
        assert!(zero.contains("zero"), "{zero}");
    }

    #[test]
    fn a_remote_probe_without_load5_is_refused() {
        let err =
            from_exec("buildbox", &exec("load1 2.5\ncpus 8\navailable 8589934592\ncpu_free 37\n", Some(0), ""), 1000)
                .expect_err("the old probe shape is not a sample");
        assert_eq!(err.kind, KIND_SAMPLE);
        assert!(err.message.contains("load5"), "names the missing field: {}", err.message);

        let sample = from_exec(
            "buildbox",
            &exec("load1 2.5\nload5 1.5\ncpus 8\navailable 8589934592\ncpu_free 37\n", Some(0), ""),
            1000,
        )
        .expect("the current probe parses");
        assert_eq!(sample.host.as_deref(), Some("buildbox"));
        assert_eq!(
            (sample.load1, sample.load5, sample.cpus, sample.available_bytes, sample.cpu_free_percent),
            (2.5, 1.5, 8, 8_589_934_592, 37)
        );
        assert_eq!(sample.live_run_terminals, None, "a remote sample carries no local terminal count");
        assert_eq!(sample.sampled_ms, 1000);
    }

    #[test]
    fn a_failed_sample_refuses_growth() {
        let failed = from_exec("buildbox", &exec("", Some(127), "sh: memory_pressure: not found"), 1000)
            .expect_err("a failing probe is a refusal");
        assert_eq!(failed.kind, KIND_SAMPLE);
        assert!(failed.message.contains("buildbox"), "names the host: {}", failed.message);
        assert!(failed.message.contains("exit status 127"), "names the status: {}", failed.message);
        assert!(failed.message.contains("memory_pressure: not found"), "names the stderr: {}", failed.message);

        let mut timed_out = exec("", Some(0), "");
        timed_out.timed_out = true;
        let timeout = from_exec("buildbox", &timed_out, 1000).expect_err("a timeout is a refusal");
        assert_eq!(timeout.kind, KIND_SAMPLE);
        assert!(timeout.message.contains("out of time"), "{}", timeout.message);

        let unusable = from_exec("buildbox", &exec("", Some(0), ""), 1000).expect_err("an empty answer is a refusal");
        assert_eq!(unusable.kind, KIND_SAMPLE);
        assert!(unusable.message.contains("unusably"), "{}", unusable.message);

        let stale = Sample {
            host: None,
            load1: 1.0,
            load5: 1.0,
            cpus: 4,
            available_bytes: 8 << 30,
            cpu_free_percent: 100,
            live_run_terminals: Some(0),
            sampled_ms: 1_000,
        };
        assert!(fresh(&stale, 1_000 + SAMPLE_MAX_AGE_MS).is_ok(), "a sample within its age is usable");
        let refused = fresh(&stale, 1_000 + SAMPLE_MAX_AGE_MS + 1).expect_err("an old sample is refused");
        assert_eq!(refused.kind, KIND_SAMPLE);
        assert!(refused.message.contains("past the"), "names the age bound: {}", refused.message);
    }

    #[test]
    fn this_host_answers_or_names_the_platform() {
        match local(3, 1_000) {
            Ok(sample) => {
                assert_eq!(sample.host, None);
                assert!(sample.cpus > 0, "a sampled host has CPUs: {sample:?}");
                if cfg!(target_os = "macos") {
                    let total = std::process::Command::new("sysctl").args(["-n", "hw.memsize"]).output().unwrap();
                    assert!(total.status.success());
                    let total: u64 = std::str::from_utf8(&total.stdout).unwrap().trim().parse().unwrap();
                    assert!((0..=100).any(|percentage| sample.available_bytes == total * percentage / 100));
                } else {
                    assert!(sample.available_bytes > 0, "a sampled host has memory: {sample:?}");
                }
                assert!(sample.load1 >= 0.0 && sample.load5 >= 0.0, "a load average is not negative: {sample:?}");
                assert!(sample.cpu_free_percent <= 100, "a free CPU percentage is at most 100: {sample:?}");
                assert_eq!(sample.live_run_terminals, Some(3));
                assert_eq!(sample.age_ms(1_500), 500);
            }
            Err(e) => {
                assert_eq!(e.kind, KIND_SAMPLE);
                assert!(e.message.contains(platform::NAME), "names the platform: {}", e.message);
                if cfg!(any(target_os = "macos", target_os = "linux")) {
                    panic!("a supported platform answered with a refusal: {}", e.message);
                }
            }
        }
    }

    #[test]
    fn the_probe_names_its_five_facts() {
        for key in ["load1 %s", "load5 %s", "cpus %s", "available %s", "cpu_free %s"] {
            assert!(PROBE.contains(key), "the probe prints {key}");
        }
    }

    #[tokio::test]
    async fn local_async_succeeds_and_zero_timeout_returns_typed_error() {
        if cfg!(any(target_os = "macos", target_os = "linux")) {
            let sample = local_async(2, 1_000).await.expect("local_async");
            assert_eq!(sample.live_run_terminals, Some(2));
            let err = platform::probe_async(Duration::ZERO).await.expect_err("zero timeout must fail");
            assert_eq!(err.kind, KIND_SAMPLE);
            assert!(err.message.contains("timed out"), "{}", err.message);
        }
    }
}
