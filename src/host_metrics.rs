//! This process's vitals for the instance registry: what it uses and what it is allowed.
//!
//! Inside a container the host-wide figures describe the machine, not the container, so limits and
//! container usage are read from the cgroup files this process is charged to, found through
//! `/proc/self/cgroup` and `/proc/self/mountinfo`, which covers cgroup v1 and v2 and a private or
//! host cgroup namespace alike. Off Linux, or where those files cannot be read, the limits fall
//! back to the host and the container-only figures are null. Nothing here fails: a figure that
//! cannot be read is null, and the heartbeat goes out regardless.

use std::{
    sync::{Mutex, OnceLock},
    time::Instant,
};

use serde_json::{Value, json};

/// cgroup v1 writes "no limit" as the largest page-aligned int64, not as a word.
const V1_UNLIMITED: f64 = 1_152_921_504_606_846_976.0;
const SELF_CGROUP: &str = "/proc/self/cgroup";
const SELF_MOUNTINFO: &str = "/proc/self/mountinfo";
const SELF_STATUS: &str = "/proc/self/status";
const SELF_SCHEDSTAT: &str = "/proc/self/schedstat";
const MEMINFO: &str = "/proc/meminfo";
const DEFAULT_CGROUP_ROOT: &str = "/sys/fs/cgroup";
const CGROUP_V1: &str = "cgroup";
const CGROUP_V2: &str = "cgroup2";
const NO_LIMIT: &str = "max";

/// The directories a process's limits can be set on: its own cgroup first, then each parent up to
/// the root of the mount, since a limit on a parent binds too.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Hierarchy {
    dirs: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CgroupVersion {
    V1,
    V2,
}

impl CgroupVersion {
    fn number(self) -> u8 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cgroup {
    version: CgroupVersion,
    cpu: Option<Hierarchy>,
    memory: Option<Hierarchy>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mount {
    root: String,
    mount_point: String,
    fs_type: String,
    super_options: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CgroupEntry {
    id: String,
    controllers: Vec<String>,
    path: String,
}

/// A limit and the directory it is set on.
#[derive(Debug, Clone, PartialEq)]
struct Limit {
    value: f64,
    dir: String,
}

/// mountinfo escapes spaces and other characters in paths as `\NNN`, in octal.
fn unescape(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let octal = bytes
            .get(i + 1..i + 4)
            .filter(|_| bytes[i] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                out.push(byte);
                i += 4;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_mountinfo(text: &str) -> Vec<Mount> {
    text.lines()
        .filter_map(|line| {
            let (pre, post) = line.split_once(" - ")?;
            let pre: Vec<&str> = pre.split(' ').collect();
            let post: Vec<&str> = post.split(' ').collect();
            (pre.len() >= 5 && post.len() >= 3).then(|| Mount {
                root: unescape(pre[3]),
                mount_point: unescape(pre[4]),
                fs_type: post[0].to_string(),
                super_options: post[2].split(',').map(String::from).collect(),
            })
        })
        .collect()
}

fn parse_cgroup_entries(text: &str) -> Vec<CgroupEntry> {
    text.lines()
        .filter(|line| !line.is_empty())
        .filter_map(|line| {
            let mut parts = line.splitn(3, ':');
            let id = parts.next()?.to_string();
            let controllers = parts.next()?;
            let path = parts.next().unwrap_or_default().to_string();
            let controllers = controllers
                .split(',')
                .filter(|name| !name.is_empty())
                .map(String::from)
                .collect();
            Some(CgroupEntry {
                id,
                controllers,
                path,
            })
        })
        .collect()
}

/// Maps a cgroup path, as `/proc/self/cgroup` gives it, to directories under the mount that shows
/// it. A mount's root is the part of the hierarchy it exposes.
fn hierarchy(prefix: &str, mount: &Mount, path: &str) -> Hierarchy {
    let relative = match mount.root.as_str() {
        "/" => path,
        root if path == root => "",
        root => path
            .strip_prefix(root)
            .filter(|rest| rest.starts_with('/'))
            .unwrap_or_default(),
    };
    let base = format!("{prefix}{}", mount.mount_point);
    let parts: Vec<&str> = relative
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    let dirs = (0..=parts.len())
        .rev()
        .map(|depth| {
            std::iter::once(base.as_str())
                .chain(parts[..depth].iter().copied())
                .collect::<Vec<_>>()
                .join("/")
        })
        .collect();
    Hierarchy { dirs }
}

/// The cgroup this process is charged to, from the two files' contents. Without mountinfo, each
/// hierarchy is assumed mounted whole under `/sys/fs/cgroup`.
fn resolve_cgroup(prefix: &str, cgroup: &str, mountinfo: Option<&str>) -> Option<Cgroup> {
    let entries = parse_cgroup_entries(cgroup);
    let mounts = mountinfo.map(parse_mountinfo).unwrap_or_else(|| {
        entries
            .iter()
            .map(
                |entry| match entry.controllers.is_empty() {
                    true => Mount {
                        root: "/".into(),
                        mount_point: DEFAULT_CGROUP_ROOT.into(),
                        fs_type: CGROUP_V2.into(),
                        super_options: Vec::new(),
                    },
                    false => Mount {
                        root: "/".into(),
                        mount_point: format!(
                            "{DEFAULT_CGROUP_ROOT}/{}",
                            entry.controllers.join(",")
                        ),
                        fs_type: CGROUP_V1.into(),
                        super_options: entry.controllers.clone(),
                    },
                },
            )
            .collect()
    });
    let v1 = |controller: &str| {
        let entry = entries
            .iter()
            .find(|entry| entry.controllers.iter().any(|name| name == controller))?;
        let mount = mounts.iter().find(|mount| {
            mount.fs_type == CGROUP_V1 && mount.super_options.iter().any(|name| name == controller)
        })?;
        Some(hierarchy(prefix, mount, &entry.path))
    };
    let (cpu, memory) = (v1("cpu"), v1("memory"));
    if cpu.is_some() || memory.is_some() {
        return Some(Cgroup {
            version: CgroupVersion::V1,
            cpu,
            memory,
        });
    }
    let unified = entries
        .iter()
        .find(|entry| entry.id == "0" && entry.controllers.is_empty())?;
    let mount = mounts.iter().find(|mount| mount.fs_type == CGROUP_V2)?;
    let found = hierarchy(prefix, mount, &unified.path);
    Some(Cgroup {
        version: CgroupVersion::V2,
        cpu: Some(found.clone()),
        memory: Some(found),
    })
}

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|text| text.trim().to_string())
}

/// The number after `key ` on its own line of a stat file.
fn stat_field(text: &str, key: &str) -> Option<f64> {
    text.lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(name, _)| *name == key)
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map(|value| value as f64)
}

/// Cores a cgroup v2 `cpu.max` allows, `None` for no limit.
fn v2_quota(text: &str) -> Option<f64> {
    let (quota, period) = text.split_once(' ')?;
    let period: f64 = period
        .trim()
        .parse()
        .ok()
        .filter(|period: &f64| *period > 0.0)?;
    (quota != NO_LIMIT)
        .then(|| quota.parse::<f64>().ok())
        .flatten()
        .map(|quota| quota / period)
}

/// Cores a cgroup v1 quota and period allow, `None` for no limit.
fn v1_quota(quota: &str, period: &str) -> Option<f64> {
    let quota: f64 = quota.parse().ok()?;
    let period: f64 = period.parse().ok()?;
    (quota > 0.0 && period > 0.0).then_some(quota / period)
}

/// Bytes a memory limit file allows, `None` for no limit.
fn memory_bytes(text: &str) -> Option<f64> {
    (text != NO_LIMIT)
        .then(|| text.parse::<f64>().ok())
        .flatten()
        .filter(|bytes| *bytes > 0.0 && *bytes < V1_UNLIMITED)
}

/// Counts the CPUs of a list such as `0-3,8,10-11`.
fn count_cpu_list(list: &str) -> Option<u32> {
    let count = list.split(',').try_fold(0u32, |count, part| {
        let part = part.trim();
        let span = match part.split_once('-') {
            Some((low, high)) => {
                high.parse::<u32>()
                    .ok()?
                    .checked_sub(low.parse::<u32>().ok()?)?
                    + 1
            }
            None => part.parse::<u32>().map(|_| 1).ok()?,
        };
        Some(count + span)
    })?;
    (count > 0).then_some(count)
}

/// The `kB` figure after `key:` in a `/proc` status file, in bytes.
fn kilobytes_field(text: &str, key: &str) -> Option<f64> {
    text.lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| *name == key)
        .and_then(|(_, value)| value.split_whitespace().next()?.parse::<f64>().ok())
        .map(|kb| kb * 1024.0)
}

fn round(value: f64, places: i32) -> f64 {
    let scale = 10f64.powi(places);
    (value * scale).round() / scale
}

/// The previous sample, which the per-interval figures are measured from.
#[derive(Debug, Default)]
struct Previous {
    cpu: Option<(Instant, f64)>,
    throttle: Option<(String, f64, f64)>,
}

/// Samples this process's vitals on each registry heartbeat.
#[derive(Debug)]
pub(crate) struct Sampler {
    prefix: String,
    cgroup: OnceLock<Option<Cgroup>>,
    previous: Mutex<Previous>,
}

impl Default for Sampler {
    fn default() -> Self {
        Self::with_prefix("")
    }
}

impl Sampler {
    /// A sampler that reads every file under `prefix`, for tests.
    fn with_prefix(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_string(),
            cgroup: OnceLock::new(),
            previous: Mutex::default(),
        }
    }

    fn path(&self, path: &str) -> String {
        format!("{}{path}", self.prefix)
    }

    fn cgroup(&self) -> Option<&Cgroup> {
        self.cgroup
            .get_or_init(|| {
                let cgroup = read(&self.path(SELF_CGROUP))?;
                let mountinfo = read(&self.path(SELF_MOUNTINFO));
                resolve_cgroup(
                    &self.prefix,
                    &cgroup,
                    mountinfo.as_deref(),
                )
            })
            .as_ref()
    }

    /// The tightest CPU quota in cores on this cgroup or a parent.
    fn cpu_quota(&self, cgroup: &Cgroup) -> Option<Limit> {
        cgroup
            .cpu
            .iter()
            .flat_map(|hierarchy| hierarchy.dirs.iter())
            .filter_map(|dir| {
                let cores = match cgroup.version {
                    CgroupVersion::V2 => v2_quota(&read(&format!("{dir}/cpu.max"))?),
                    CgroupVersion::V1 => v1_quota(
                        &read(&format!("{dir}/cpu.cfs_quota_us"))?,
                        &read(&format!("{dir}/cpu.cfs_period_us"))?,
                    ),
                }?;
                Some(Limit {
                    value: cores,
                    dir: dir.clone(),
                })
            })
            .filter(|limit| limit.value > 0.0)
            .min_by(|a, b| a.value.total_cmp(&b.value))
    }

    /// The tightest memory limit in bytes on this cgroup or a parent.
    fn memory_limit(&self, cgroup: &Cgroup) -> Option<Limit> {
        let file = match cgroup.version {
            CgroupVersion::V2 => "memory.max",
            CgroupVersion::V1 => "memory.limit_in_bytes",
        };
        cgroup
            .memory
            .iter()
            .flat_map(|hierarchy| hierarchy.dirs.iter())
            .filter_map(|dir| {
                let bytes = memory_bytes(&read(&format!("{dir}/{file}"))?)?;
                Some(Limit {
                    value: bytes,
                    dir: dir.clone(),
                })
            })
            .min_by(|a, b| a.value.total_cmp(&b.value))
    }

    /// Memory the cgroup uses less its inactive file cache: the working set a container runtime
    /// compares against the limit.
    fn working_set(&self, cgroup: &Cgroup, dir: &str) -> Option<f64> {
        let (usage, inactive) = match cgroup.version {
            CgroupVersion::V2 => ("memory.current", "inactive_file"),
            CgroupVersion::V1 => (
                "memory.usage_in_bytes",
                "total_inactive_file",
            ),
        };
        let usage: f64 = read(&format!("{dir}/{usage}"))?.parse().ok()?;
        let inactive = read(&format!("{dir}/memory.stat"))
            .and_then(|text| stat_field(&text, inactive))
            .unwrap_or_default();
        Some((usage - inactive).max(0.0))
    }

    /// The CPUs this process may run on.
    fn allowed_cpus(&self) -> f64 {
        read(&self.path(SELF_STATUS))
            .and_then(|status| {
                status
                    .lines()
                    .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
                    .and_then(|list| count_cpu_list(list.trim()))
            })
            .map(f64::from)
            .or_else(|| {
                std::thread::available_parallelism()
                    .ok()
                    .map(|cpus| cpus.get() as f64)
            })
            .unwrap_or(1.0)
    }

    /// The share of CPU periods since the previous sample in which the cgroup holding the quota
    /// was throttled. `None` on the first sample, or when the quota moved to another cgroup.
    fn throttled(&self, previous: &mut Previous, dir: &str) -> Option<f64> {
        let text = read(&format!("{dir}/cpu.stat"))?;
        let periods = stat_field(&text, "nr_periods")?;
        let throttled = stat_field(&text, "nr_throttled")?;
        let before = previous
            .throttle
            .replace((dir.to_string(), periods, throttled));
        let (before_dir, before_periods, before_throttled) = before?;
        if before_dir != dir {
            return None;
        }
        let elapsed = periods - before_periods;
        Some(match elapsed > 0.0 {
            true => round(
                (throttled - before_throttled) / elapsed,
                3,
            ),
            false => 0.0,
        })
    }

    /// Cores this process used since the previous sample, from its time on CPU.
    fn cpu(&self, previous: &mut Previous) -> Option<f64> {
        let on_cpu: f64 = read(&self.path(SELF_SCHEDSTAT))?
            .split_whitespace()
            .next()?
            .parse()
            .ok()?;
        let now = Instant::now();
        let (before_at, before_on_cpu) = previous.cpu.replace((now, on_cpu))?;
        let elapsed = now.duration_since(before_at).as_nanos() as f64;
        (elapsed > 0.0).then(|| round((on_cpu - before_on_cpu) / elapsed, 3))
    }

    /// One sample, keyed as pg-boss keys `InstanceMetrics`. Figures with no Rust counterpart (the
    /// JavaScript heap and event loop) are null.
    pub(crate) fn check(&self) -> Value {
        let cgroup = self.cgroup();
        let mut previous = self
            .previous
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cpu = self.cpu(&mut previous);
        let quota = cgroup.and_then(|cgroup| self.cpu_quota(cgroup));
        let memory_limit = cgroup.and_then(|cgroup| self.memory_limit(cgroup));
        let cpus = self.allowed_cpus();
        let cpu_limit = quota.as_ref().map_or(cpus, |quota| quota.value.min(cpus));
        let cpu_throttled = quota
            .as_ref()
            .and_then(|quota| self.throttled(&mut previous, &quota.dir));
        let memory_used = cgroup
            .zip(memory_limit.as_ref())
            .and_then(|(cgroup, limit)| self.working_set(cgroup, &limit.dir));
        let host_memory =
            || read(&self.path(MEMINFO)).and_then(|text| kilobytes_field(&text, "MemTotal"));
        let rss = read(&self.path(SELF_STATUS)).and_then(|text| kilobytes_field(&text, "VmRSS"));
        json!({
            "cgroup": cgroup.map(|cgroup| cgroup.version.number()),
            "cpu": cpu,
            "cpuLimit": round(cpu_limit, 3),
            "cpuThrottled": cpu_throttled,
            "rss": rss,
            "heapUsed": Value::Null,
            "heapLimit": Value::Null,
            "memoryUsed": memory_used,
            "memoryLimit": memory_limit.map(|limit| limit.value).or_else(host_memory),
            "loopDelay": Value::Null,
            "loopDelayMax": Value::Null,
            "loopUtilization": Value::Null,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V2_CGROUP: &str = "0::/system.slice/app.service\n";
    const V2_MOUNTINFO: &str =
        "35 24 0:30 / /sys/fs/cgroup rw,nosuid shared:9 - cgroup2 cgroup2 rw,nsdelegate\n";
    const V1_CGROUP: &str = "4:memory:/docker/abc\n3:cpu,cpuacct:/docker/abc\n0::/\n";
    const V1_MOUNTINFO: &str = "\
40 30 0:35 /docker/abc /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory
41 30 0:36 /docker/abc /sys/fs/cgroup/cpu,cpuacct ro - cgroup cgroup rw,cpu,cpuacct
";

    #[test]
    fn unescapes_octal_sequences() {
        assert_eq!(
            unescape(r"/mnt/my\040disk"),
            "/mnt/my disk"
        );
        assert_eq!(unescape(r"no\escape"), r"no\escape");
    }

    #[test]
    fn finds_a_v2_cgroup_and_its_parents() {
        let cgroup = resolve_cgroup("", V2_CGROUP, Some(V2_MOUNTINFO)).unwrap();
        assert_eq!(cgroup.version, CgroupVersion::V2);
        assert_eq!(
            cgroup.cpu.unwrap().dirs,
            vec![
                "/sys/fs/cgroup/system.slice/app.service",
                "/sys/fs/cgroup/system.slice",
                "/sys/fs/cgroup",
            ]
        );
    }

    #[test]
    fn a_v1_mount_root_hides_the_container_path() {
        let cgroup = resolve_cgroup("/x", V1_CGROUP, Some(V1_MOUNTINFO)).unwrap();
        assert_eq!(cgroup.version, CgroupVersion::V1);
        assert_eq!(
            cgroup.memory.unwrap().dirs,
            vec!["/x/sys/fs/cgroup/memory"]
        );
        assert_eq!(
            cgroup.cpu.unwrap().dirs,
            vec!["/x/sys/fs/cgroup/cpu,cpuacct"]
        );
    }

    #[test]
    fn assumes_the_usual_layout_without_mountinfo() {
        let cgroup = resolve_cgroup("", V2_CGROUP, None).unwrap();
        assert_eq!(cgroup.version, CgroupVersion::V2);
        assert!(resolve_cgroup("", "", None).is_none());
    }

    #[test]
    fn reads_quotas_and_limits() {
        assert_eq!(v2_quota("50000 100000"), Some(0.5));
        assert_eq!(v2_quota("max 100000"), None);
        assert_eq!(v1_quota("150000", "100000"), Some(1.5));
        assert_eq!(v1_quota("-1", "100000"), None);
        assert_eq!(memory_bytes("max"), None);
        assert_eq!(
            memory_bytes("9223372036854771712"),
            None
        );
        assert_eq!(
            memory_bytes("536870912"),
            Some(536_870_912.0)
        );
    }

    #[test]
    fn counts_cpu_lists() {
        assert_eq!(count_cpu_list("0-3,8,10-11"), Some(7));
        assert_eq!(count_cpu_list("0"), Some(1));
        assert_eq!(count_cpu_list("x"), None);
    }

    #[test]
    fn reads_stat_and_status_fields() {
        let stat = "nr_periods 10\nnr_throttled 3\n";
        assert_eq!(
            stat_field(stat, "nr_throttled"),
            Some(3.0)
        );
        assert_eq!(stat_field(stat, "missing"), None);
        let status = "Name:\tapp\nVmRSS:\t  2048 kB\n";
        assert_eq!(
            kilobytes_field(status, "VmRSS"),
            Some(2_097_152.0)
        );
    }

    #[test]
    fn samples_a_fake_container() {
        let root = std::env::temp_dir().join(format!(
            "pgboss-metrics-{}",
            std::process::id()
        ));
        let prefix = root.to_string_lossy().to_string();
        let dir = root.join("sys/fs/cgroup/app");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(root.join("proc/self")).unwrap();
        let write = |path: &std::path::Path, text: &str| std::fs::write(path, text).unwrap();
        write(
            &root.join("proc/self/cgroup"),
            "0::/app\n",
        );
        write(
            &root.join("proc/self/mountinfo"),
            V2_MOUNTINFO,
        );
        write(
            &root.join("proc/self/status"),
            "Cpus_allowed_list:\t0-7\nVmRSS:\t1 kB\n",
        );
        write(&dir.join("cpu.max"), "200000 100000");
        write(
            &dir.join("cpu.stat"),
            "nr_periods 10\nnr_throttled 1\n",
        );
        write(&dir.join("memory.max"), "1048576");
        write(&dir.join("memory.current"), "4096");
        write(
            &dir.join("memory.stat"),
            "inactive_file 1024\n",
        );

        let sampler = Sampler::with_prefix(&prefix);
        let first = sampler.check();
        assert_eq!(first["cgroup"], json!(2));
        assert_eq!(first["cpuLimit"], json!(2.0));
        assert_eq!(first["cpuThrottled"], Value::Null);
        assert_eq!(first["memoryLimit"], json!(1_048_576.0));
        assert_eq!(first["memoryUsed"], json!(3072.0));
        assert_eq!(first["rss"], json!(1024.0));
        write(
            &dir.join("cpu.stat"),
            "nr_periods 20\nnr_throttled 6\n",
        );
        assert_eq!(
            sampler.check()["cpuThrottled"],
            json!(0.5)
        );
        std::fs::remove_dir_all(&root).unwrap();
    }
}
