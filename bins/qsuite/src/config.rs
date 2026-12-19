use crate::*;
use serde::Deserialize;
use std::{collections::BTreeMap, env};

#[derive(clap::Args)]
pub struct Options {
    #[arg(long, global = true, env = "QSUITE_PROFILE")]
    profile: Option<String>,
    #[arg(long, global = true, env = "QSUITE_URL")]
    url: Option<String>,
    #[arg(long, global = true, env = "QSUITE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    #[arg(long, global = true, env = "QSUITE_STUDY")]
    study: Option<String>,
    #[arg(long, global = true)]
    timeout: Option<u64>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Credentials {
    default_profile: Option<String>,
    profiles: BTreeMap<String, Profile>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Profile {
    url: String,
    token: String,
    timeout_secs: Option<u64>,
}
#[derive(Default, Deserialize)]
struct Project {
    profile: Option<String>,
    study: Option<String>,
    sdk_dir: Option<PathBuf>,
}
pub struct Config {
    pub profile: Option<String>,
    pub study: Option<String>,
    pub url: String,
    pub token: String,
    pub timeout: u64,
    pub sdk: PathBuf,
}
pub const SDK: &str = ".qsuite/sdk/qsuite-strategy-sdk";
impl Options {
    pub fn load(self, init: bool) -> Result<Config> {
        let cwd = env::current_dir()?;
        let root = cwd
            .ancestors()
            .find(|p| !init && p.join(".qsuite.toml").is_file());
        let project: Project = match root {
            Some(dir) => toml::from_str(&fs::read_to_string(dir.join(".qsuite.toml"))?)?,
            None => Project::default(),
        };
        let path = env::var_os("QSUITE_CLIENT_CONFIG")
            .map(PathBuf::from)
            .or_else(|| env::home_dir().map(|p| p.join(".config/qsuite/client.toml")));
        let mut credentials = Credentials::default();
        if let Some(path) = path
            && path.try_exists()?
        {
            let file = fs::File::open(&path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if file.metadata()?.permissions().mode() & 0o077 != 0 {
                    eprintln!(
                        "warning: {} is accessible to others; use chmod 600",
                        path.display()
                    );
                }
            }
            credentials = toml::from_str(&std::io::read_to_string(file)?)
                .map_err(|e: toml::de::Error| format!("{}: {}", path.display(), e.message()))?;
        }
        let profile = self
            .profile
            .or(project.profile)
            .or(credentials.default_profile);
        let selected = profile
            .as_ref()
            .and_then(|key| credentials.profiles.remove(key))
            .unwrap_or_default();
        Ok(Config {
            profile,
            study: self.study.or(project.study),
            url: self.url.unwrap_or(selected.url),
            token: self.token.unwrap_or(selected.token),
            timeout: self.timeout.or(selected.timeout_secs).unwrap_or(60),
            sdk: root
                .unwrap_or(&cwd)
                .join(project.sdk_dir.unwrap_or_else(|| SDK.into())),
        })
    }
}
impl Config {
    pub fn study_path(&self, target: Option<&str>) -> Result<String> {
        let study = target
            .or(self.study.as_deref())
            .ok_or("specify --study or configure .qsuite.toml")?;
        Ok(format!("studies/{}", encode(study)))
    }
}
