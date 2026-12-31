#[cfg(not(target_os = "macos"))]
use crate::config;
use anyhow::Result;
#[cfg(target_os = "linux")]
use std::fs;
use std::{env, path::PathBuf};

pub fn state() -> Result<PathBuf> {
    if let Some(s) = env::var_os("VAPOR_GRID_STATE").filter(|s| !s.is_empty()) {
        return Ok(s.into());
    }
    #[cfg(target_os = "macos")]
    // SAFETY: getuid has no preconditions.
    return Ok(format!("/private/tmp/vapor-grid-{}", unsafe { libc::getuid() }).into());
    #[cfg(target_os = "linux")]
    return Ok(config::home()?.join(".local/state/vapor-grid"));
    #[cfg(windows)]
    return Ok(env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .unwrap_or(config::home()?.join("AppData/Local"))
        .join("Vapor/Grid"));
}

// Preserve process identity in the on-disk queue across upgrades. Zero means
// unreadable, so an error cannot make a running job lose its reservation.
pub fn started(pid: u32) -> Option<u64> {
    if pid == 0 {
        return None;
    }
    os::started(pid)
}

#[cfg(unix)]
fn load() -> Option<f64> {
    let mut averages = [0.; 2];
    // SAFETY: getloadavg writes at most two doubles to the two-element buffer.
    if unsafe { libc::getloadavg(averages.as_mut_ptr(), 2) } != 2 {
        return None;
    }
    Some(averages[0].min(averages[1]) / std::thread::available_parallelism().ok()?.get() as f64)
}

pub struct Capacity {
    pub pool: f64,
    pub paused: bool,
    pub free: Option<f64>,
    pub pressure: Option<f64>,
    pub load: Option<f64>,
}
impl Capacity {
    // A fresh reading can cover several admissions before the first process
    // allocates its memory. Charge the whole reservation set against it.
    pub fn admission_pool(&self) -> f64 {
        self.free.map_or(self.pool, |gb| self.pool.min(gb))
    }

    pub fn read(limit: f64) -> Self {
        let memory = os::memory();
        let pressure = env::var("VAPOR_GRID_SQUEEZE")
            .map(|s| s.parse().ok())
            .unwrap_or_else(|_| memory.map(|m| m.0));
        #[cfg(unix)]
        let sample = load;
        #[cfg(windows)]
        let sample = os::load;
        let load = env::var("VAPOR_GRID_LOAD")
            .map(|s| s.parse().ok())
            .unwrap_or_else(|_| sample());
        let (soft, hard) = if cfg!(target_os = "macos") {
            (0.25, 0.40)
        } else {
            (0.8, 0.9)
        };
        let paused = !pressure.is_some_and(|p| (0.0..=hard).contains(&p))
            || !load.is_some_and(|l| (0.0..2.0).contains(&l));
        let busy = pressure.is_some_and(|p| p > soft)
            || load.is_some_and(|l| l >= if cfg!(windows) { 0.95 } else { 1.0 });
        let max = memory.map_or(limit, |m| limit.min(m.1));
        Self {
            pool: max
                * if paused {
                    0.3
                } else if busy {
                    0.6
                } else {
                    1.
                },
            paused,
            free: memory.and_then(|m| m.2),
            pressure,
            load,
        }
    }
}

#[cfg(target_os = "linux")]
mod os {
    use super::*;
    use std::path::{Component, Path};
    pub fn started(pid: u32) -> Option<u64> {
        match fs::read(format!("/proc/{pid}/stat")) {
            Ok(stat) => birth(&stat),
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    || e.raw_os_error() == Some(libc::ESRCH) =>
            {
                None
            }
            Err(_) => Some(0),
        }
    }
    fn birth(stat: &[u8]) -> Option<u64> {
        // A process name may contain newlines, invalid UTF-8, and ')'.
        let (_, tail) = stat.split_at(
            stat.iter()
                .rposition(|&b| b == b')')
                .map_or(stat.len(), |i| i + 1),
        );
        let mut fields = tail
            .split(u8::is_ascii_whitespace)
            .filter(|s| !s.is_empty());
        if matches!(fields.next(), Some(b"Z" | b"X")) {
            return None;
        }
        Some(
            fields
                .nth(18)
                .and_then(|s| std::str::from_utf8(s).ok()?.parse().ok())
                .unwrap_or(0),
        )
    }
    fn limits(info: &str, cgroup: &str, root: &Path) -> Option<(f64, f64, Option<f64>)> {
        let kb = |name: &str| {
            info.lines()
                .find_map(|s| s.strip_prefix(name))?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        };
        let mut total = kb("MemTotal:")?;
        let mut free = kb("MemAvailable:")?;
        if free > total {
            return None;
        }
        if let Some(path) = cgroup.lines().find_map(|line| line.strip_prefix("0::/")) {
            let path = Path::new(path);
            if path
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
            {
                return None;
            }
            let dir = root.join(path);
            for parent in dir.ancestors().take_while(|p| p.starts_with(root)) {
                let max = match fs::read_to_string(parent.join("memory.max")) {
                    Ok(s) if s.trim() == "max" => continue,
                    Ok(s) => s.trim().parse::<u64>().ok()?,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(_) => return None,
                };
                let current = fs::read_to_string(parent.join("memory.current"))
                    .ok()?
                    .trim()
                    .parse::<u64>()
                    .ok()?;
                total = total.min(max);
                free = free.min(max.saturating_sub(current));
            }
        }
        let gb = 1_073_741_824.;
        (total > 0).then(|| {
            (
                1. - free as f64 / total as f64,
                total as f64 / gb,
                Some(free as f64 / gb),
            )
        })
    }
    pub fn memory() -> Option<(f64, f64, Option<f64>)> {
        limits(
            &fs::read_to_string("/proc/meminfo").ok()?,
            &fs::read_to_string("/proc/self/cgroup").unwrap_or_default(),
            Path::new("/sys/fs/cgroup"),
        )
    }
    #[test]
    fn vps_and_parent_limits() {
        let folder = tempfile::tempdir().unwrap();
        let info = "MemTotal: 4194304 kB\nMemAvailable: 3145728 kB\n";
        assert_eq!(limits(info, "", folder.path()), Some((0.25, 4., Some(3.))));
        fs::write(folder.path().join("memory.max"), "1073741824\n").unwrap();
        fs::write(folder.path().join("memory.current"), "536870912\n").unwrap();
        assert_eq!(
            limits(info, "0::/nested", folder.path()),
            Some((0.5, 1., Some(0.5)))
        );
        assert!(limits(info, "0::/../../oops", folder.path()).is_none());
        assert!(limits("", "", folder.path()).is_none());
        assert_eq!(
            birth(b"1 (ab) \xff\n) R 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 987"),
            Some(987)
        );
        assert_eq!(birth(b"1 (job) Z 0"), None);
    }
}

#[cfg(target_os = "macos")]
mod os {
    use std::{
        ffi::CStr,
        mem::{size_of, zeroed},
        process::Command,
    };
    pub fn started(pid: u32) -> Option<u64> {
        let pid = i32::try_from(pid).ok()?;
        // SAFETY: PROC_PIDTBSDINFO matches proc_bsdinfo. We supply the size
        // of the writable struct and check the number of bytes returned.
        unsafe {
            let mut info: libc::proc_bsdinfo = zeroed();
            let size = size_of::<libc::proc_bsdinfo>() as i32;
            if libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdinfo).cast(),
                size,
            ) != size
            {
                return (std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH))
                    .then_some(0);
            }
            (info.pbi_status != 5)
                .then_some(info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec)
        }
    }
    fn sysctl(key: &CStr) -> Option<u64> {
        let mut bytes = 0u64;
        let mut size = size_of::<u64>();
        // SAFETY: key is NUL terminated and the output length matches bytes.
        let rc = unsafe {
            libc::sysctlbyname(
                key.as_ptr(),
                (&mut bytes as *mut u64).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        (rc == 0).then_some(bytes)
    }
    pub fn memory() -> Option<(f64, f64, Option<f64>)> {
        let total = sysctl(c"hw.memsize")?;
        let used = sysctl(c"vm.compressor_bytes_used").or_else(|| {
            let output = Command::new("/usr/bin/vm_stat")
                .env("LC_ALL", "C")
                .output()
                .ok()?;
            let report = std::str::from_utf8(&output.stdout).ok()?;
            let pages = report
                .lines()
                .find_map(|s| s.strip_prefix("Pages occupied by compressor:"))?
                .trim()
                .trim_end_matches('.')
                .parse::<u64>()
                .ok()?;
            pages.checked_mul(
                report
                    .split("page size of ")
                    .nth(1)?
                    .split_whitespace()
                    .next()?
                    .parse()
                    .ok()?,
            )
        })?;
        (total > 0 && used <= total).then(|| (used as f64 / total as f64, f64::INFINITY, None))
    }
}

#[cfg(windows)]
mod os {
    use windows_sys::Win32::{
        Foundation::*,
        System::{SystemInformation::*, Threading::*},
    };
    fn ticks(t: FILETIME) -> u64 {
        (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime)
    }
    pub fn started(pid: u32) -> Option<u64> {
        let [mut birth, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
        // SAFETY: OpenProcess grants query and wait access. Each pointer
        // refers to a writable FILETIME and the handle is closed once.
        unsafe {
            let handle = OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
                0,
                pid,
            );
            if handle.is_null() {
                return (GetLastError() != ERROR_INVALID_PARAMETER).then_some(0);
            }
            let result = if WaitForSingleObject(handle, 0) == WAIT_OBJECT_0 {
                None
            } else if GetProcessTimes(handle, &mut birth, &mut exit, &mut kernel, &mut user) != 0 {
                Some(ticks(birth))
            } else {
                Some(0)
            };
            CloseHandle(handle);
            result
        }
    }
    pub fn memory() -> Option<(f64, f64, Option<f64>)> {
        let mut m = MEMORYSTATUSEX {
            dwLength: std::mem::size_of::<MEMORYSTATUSEX>() as u32,
            ..Default::default()
        };
        // SAFETY: dwLength identifies the writable struct.
        if unsafe { GlobalMemoryStatusEx(&mut m) } == 0 || m.ullTotalPhys == 0 {
            return None;
        }
        Some((
            1. - m.ullAvailPhys as f64 / m.ullTotalPhys as f64,
            m.ullTotalPhys as f64 / 1073741824.,
            None,
        ))
    }
    pub fn load() -> Option<f64> {
        fn sample() -> Option<(u64, u64)> {
            let [mut idle, mut kernel, mut user] = [FILETIME::default(); 3];
            // SAFETY: all three output pointers have type FILETIME.
            if unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } == 0 {
                return None;
            }
            Some((ticks(idle), ticks(kernel) + ticks(user)))
        }
        let (idle, all) = sample()?;
        std::thread::sleep(std::time::Duration::from_millis(100));
        let (idle2, all2) = sample()?;
        Some(1. - idle2.checked_sub(idle)? as f64 / all2.checked_sub(all)? as f64)
    }
}

#[test]
fn recognizes_own_process() {
    assert!(started(std::process::id()).unwrap() > 0);
}
