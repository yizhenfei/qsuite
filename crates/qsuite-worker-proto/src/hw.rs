pub fn detect_cpu_cores() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}
pub fn detect_total_memory_mb() -> u64 {
    static MB: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MB.get_or_init(|| {
        #[cfg(target_os = "linux")]
        if let Ok(mem) = std::fs::read_to_string("/proc/meminfo")
            && let Some(kb) = mem
                .lines()
                .find_map(|l| l.strip_prefix("MemTotal:"))
                .and_then(|s| s.split_whitespace().next()?.parse::<u64>().ok())
        {
            return kb / 1024;
        }
        #[cfg(target_os = "macos")]
        if let Ok(out) = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            && let Ok(bytes) = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>()
        {
            return bytes / 1048576;
        }
        0
    })
}
