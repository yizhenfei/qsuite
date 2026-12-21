use crate::*;
use sha2::{Digest, Sha256};
use std::{io::Write, path::Component};
pub fn hash(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

pub fn init(c: &Client, no_sdk: bool, force: bool) -> Result<Value> {
    let project = compact(
        json!({"profile":c.cfg.profile,"study":c.cfg.study,"factors_dir":"factors","strategies_dir":"strategies","sdk_dir":config::SDK}),
    );
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .create_new(!force)
        .open(".qsuite.toml")
        .map_err(|e| format!(".qsuite.toml: {e} (use --force to overwrite)"))?;
    file.write_all(toml::to_string(&project)?.as_bytes())?;
    let ignore = Path::new(".gitignore");
    let old = if ignore.try_exists()? {
        fs::read_to_string(ignore)?
    } else {
        String::new()
    };
    if !old
        .lines()
        .any(|s| matches!(s.trim(), ".qsuite/" | "/.qsuite/"))
    {
        let mut out = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(ignore)?;
        if !old.is_empty() && !old.ends_with('\n') {
            writeln!(out)?
        }
        writeln!(out, ".qsuite/")?;
    }
    if !Path::new("AGENTS.md").try_exists()? {
        let study = c
            .cfg
            .study
            .as_deref()
            .unwrap_or("(set study in .qsuite.toml)");
        fs::write(
            "AGENTS.md",
            format!(
                "# QSuite\n\nStudy {study}\n\nKeep factors in `factors/` and strategies in `strategies/`. Markets supported: `cn_a` (cross-sectional) and `crypto` (time-series CTA). Run `qsuite capabilities --json` (or `qsuite capabilities --market crypto --json`) before research. Keep OOS data out of parameter selection.\n"
            ),
        )?;
    }
    if !no_sdk {
        if c.cfg.url.is_empty() {
            eprintln!("Set QSUITE_URL and run qsuite sdk sync to install the SDK.")
        } else {
            sync(c, &c.cfg.sdk)?;
        }
    }
    Ok(project)
}
pub fn sync(c: &Client, dir: &Path) -> Result<Value> {
    let v = c.get("strategy-sdk")?;
    let fp = required(&v, "sdk_fingerprint")?;
    let files = v["files"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("empty SDK")?;
    let mut verified = std::collections::BTreeMap::new();
    for f in files {
        let path = Path::new(required(f, "path")?);
        let content = required(f, "content")?;
        if path.as_os_str().is_empty()
            || path
                .components()
                .any(|p| !matches!(p, Component::Normal(_)))
            || path.starts_with(".sdk-fingerprint")
            || verified.insert(path, content).is_some()
        {
            return Err(format!("invalid SDK path {}", path.display()).into());
        }
        if hash(content) != required(f, "sha256")? {
            return Err(format!("sha256 mismatch for {}", path.display()).into());
        }
    }
    fs::create_dir_all(dir)?;
    let root = dir.canonicalize()?;
    for (path, content) in verified
        .into_iter()
        .chain([(Path::new(".sdk-fingerprint"), fp)])
    {
        let dest = root.join(path);
        let mut parent = root.clone();
        for part in path.parent().unwrap().components() {
            parent.push(part);
            if parent.is_symlink() {
                return Err("SDK path contains symlink".into());
            }
            fs::create_dir_all(&parent)?;
        }
        let tmp = parent.join(format!(".qsuite-{}.tmp", std::process::id()));
        let mut file = fs::File::create_new(&tmp)?;
        if let Err(e) = file
            .write_all(content.as_bytes())
            .and_then(|_| fs::rename(&tmp, &dest))
        {
            let _ = fs::remove_file(tmp);
            return Err(e.into());
        }
    }
    Ok(json!({"dir":dir,"sdk_fingerprint":fp,"files":files.len()}))
}
