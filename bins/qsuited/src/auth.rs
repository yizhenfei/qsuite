use argon2::{
    Argon2, Params, PasswordHash, PasswordVerifier,
    password_hash::{
        Output,
        rand_core::{OsRng, RngCore},
    },
};
use axum::{
    extract::ConnectInfo,
    http::{HeaderMap, Uri, header, request::Parts},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use hmac::{Hmac, Mac};
use qsuite_factor_service::StudyStatus;
use qsuite_storage::config::{ApiTokenRole, AuthConfig, CookieSecureMode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, digest::CtOutput};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;

type Signature = Hmac<Sha256>;

#[derive(Clone)]
pub struct AuthService(Option<Arc<EnabledAuth>>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthPrincipal {
    pub subject: String,
    pub role: ApiTokenRole,
    pub via_token: bool,
    pub principal_id: Option<String>,
}

impl AuthPrincipal {
    pub fn task_actor(&self) -> qsuite_jobs::TaskActor {
        match self.role {
            ApiTokenRole::Admin => qsuite_jobs::TaskActor::Admin,
            ApiTokenRole::ReadOnly => qsuite_jobs::TaskActor::ReadOnly,
            ApiTokenRole::Research => match &self.principal_id {
                Some(id) => qsuite_jobs::TaskActor::Research {
                    principal_id: id.clone(),
                },
                None => qsuite_jobs::TaskActor::ReadOnly,
            },
        }
    }
}

pub(crate) fn principal_id_from_digest(digest: &[u8; 32]) -> String {
    let mut h = Sha256::new();
    h.update(b"qsuite:principal:v1\0");
    h.update(digest);
    format!("{:x}", h.finalize())
}

struct ParsedApiToken {
    name: String,
    role: ApiTokenRole,
    digest: [u8; 32],
    enabled: bool,
}

pub(crate) struct EnabledAuth {
    api_tokens: Vec<ParsedApiToken>,
    config: AuthConfig,
    dummy_hash: Option<String>,
    key: [u8; 32],
    limiter: LoginRateLimiter,
    workers: Arc<tokio::sync::Semaphore>,
}

#[derive(Deserialize, Serialize)]
struct Session {
    u: String,
    iat: u64,
    exp: u64,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn session_key(home: &Path) -> io::Result<Vec<u8>> {
    let path = home.join("auth_session.key");
    let read = || {
        let text = fs::read_to_string(&path)?;
        let hex = text.trim();
        if hex.len() != 64 || !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(invalid("invalid auth_session.key"));
        }
        Ok((0..64)
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("validated hex"))
            .collect())
    };
    match read() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        result => return result,
    }
    fs::create_dir_all(home)?;
    let mut bytes = [0u8; 32];
    OsRng.try_fill_bytes(&mut bytes).map_err(io::Error::other)?;
    let mut file = NamedTempFile::new_in(home)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    let mut encoded = Vec::with_capacity(64);
    for byte in bytes {
        write!(encoded, "{byte:02x}")?;
    }
    file.write_all(&encoded)?;
    qsuite_storage::fs::sync_file_for_path(file.as_file(), &path)?;
    match file.persist_noclobber(path.clone()) {
        Ok(_) => Ok(bytes.to_vec()),
        Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => read(),
        Err(e) => Err(e.error),
    }
}

fn dummy_hash(encoded: &str) -> io::Result<String> {
    let error = || invalid("auth.password_hash must be a valid Argon2id PHC string");
    let mut hash = PasswordHash::new(encoded).map_err(|_| error())?;
    if hash.algorithm.as_str() != "argon2id"
        || !matches!(hash.version, None | Some(16 | 19))
        || Params::try_from(&hash).is_err()
        || ["m", "t", "p"]
            .iter()
            .any(|name| hash.params.get_decimal(*name).is_none())
        || hash
            .salt
            .and_then(|salt| salt.decode_b64(&mut [0; 64]).ok().map(|s| s.len()))
            .unwrap_or_default()
            < 8
    {
        return Err(error());
    }
    let size = hash.hash.ok_or_else(error)?.len();
    hash.hash = Some(Output::new(&vec![0; size]).map_err(|_| error())?);
    Ok(hash.to_string())
}

impl AuthService {
    pub fn disabled() -> Self {
        Self(None)
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn enabled(&self) -> Option<&Arc<EnabledAuth>> {
        self.0.as_ref()
    }

    pub fn from_config(mut config: AuthConfig, home_dir: &Path) -> io::Result<Self> {
        let mut names = HashSet::new();
        let mut api_tokens = Vec::new();
        for token in std::mem::take(&mut config.api_tokens) {
            let name = token.name.trim().to_owned();
            if name.is_empty() || !names.insert(name.clone()) {
                return Err(invalid(
                    "auth.api_tokens names must be unique and non-blank",
                ));
            }
            let hex = token.token_hash.strip_prefix("sha256:")
                .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')))
                .ok_or_else(|| invalid("auth.api_tokens token_hash must be sha256: followed by 64 lowercase hex digits"))?;
            let mut digest = [0; 32];
            for (i, byte) in digest.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).expect("validated hex");
            }
            api_tokens.push(ParsedApiToken {
                name,
                role: token.role,
                digest,
                enabled: token.enabled,
            });
        }
        let token_only = config.username.trim().is_empty()
            && config.password_hash.trim().is_empty()
            && !api_tokens.is_empty();
        if !token_only && config.username.trim().is_empty() {
            return Err(invalid("auth.username cannot be blank"));
        }
        if !(1..=365).contains(&config.session_ttl_days) {
            return Err(invalid("auth.session_ttl_days must be in 1..=365"));
        }
        if config.max_failed_attempts == 0 {
            return Err(invalid("auth.max_failed_attempts must be positive"));
        }
        if config.lockout_secs == 0 {
            return Err(invalid("auth.lockout_secs must be positive"));
        }
        let dummy_hash = if token_only {
            None
        } else {
            Some(dummy_hash(&config.password_hash)?)
        };
        let secret = match config.session_secret.take().filter(|s| !s.is_empty()) {
            Some(s) => s.into_bytes(),
            None => session_key(home_dir)?,
        };
        let key = Sha256::new()
            .chain_update(secret)
            .chain_update([0])
            .chain_update(config.password_hash.as_bytes())
            .finalize()
            .into();
        Ok(Self(Some(Arc::new(EnabledAuth {
            key,
            dummy_hash,
            api_tokens,
            limiter: LoginRateLimiter::default(),
            config,
            workers: Arc::new(tokio::sync::Semaphore::new(4)),
        }))))
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn header_text<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

pub(crate) enum LoginError {
    Invalid,
    Locked(u64),
    Worker(tokio::task::JoinError),
}

pub(crate) fn authorize_create_study(
    role: ApiTokenRole,
    set_default: bool,
) -> Result<(), &'static str> {
    if set_default && role != ApiTokenRole::Admin {
        return Err("setting default study requires admin role");
    }
    Ok(())
}

pub(crate) fn authorize_update_study(
    role: ApiTokenRole,
    status: Option<StudyStatus>,
) -> Result<(), &'static str> {
    if role == ApiTokenRole::Admin {
        return Ok(());
    }
    if role == ApiTokenRole::ReadOnly {
        return Err("readonly token cannot perform write operations");
    }
    match status {
        None | Some(StudyStatus::Completed | StudyStatus::Voided) => Ok(()),
        Some(StudyStatus::Active) => {
            Err("setting study status to 'active' requires admin role (perform in Web console)")
        }
    }
}

pub(crate) fn authorize(
    role: ApiTokenRole,
    method: &axum::http::Method,
    path: &str,
) -> Result<(), &'static str> {
    use axum::http::Method;
    if role == ApiTokenRole::Admin {
        return Ok(());
    }
    let denied = if role == ApiTokenRole::ReadOnly {
        Err("readonly token is not permitted for this operation")
    } else {
        Err("role 'research' is not permitted for this operation")
    };
    let Some(normalized) = path
        .strip_prefix("/api/")
        .or_else(|| path.strip_prefix('/'))
    else {
        return denied;
    };
    let segments: Vec<_> = normalized.trim_end_matches('/').split('/').collect();
    if segments.contains(&"") {
        return denied;
    }
    if matches!(*method, Method::GET | Method::HEAD) {
        if matches!(
            segments.as_slice(),
            ["studies", _, "factor-score-exports", ..]
        ) {
            return if role == ApiTokenRole::ReadOnly {
                Err("readonly token cannot access factor score exports")
            } else {
                Ok(())
            };
        }
        if matches!(segments.as_slice(), ["studies", _, "data", ..]) {
            return if role == ApiTokenRole::ReadOnly {
                Err("readonly token cannot access study data exports")
            } else {
                Ok(())
            };
        }
        let read_allowed = matches!(
            segments.as_slice(),
            ["auth", "me"]
                | ["capabilities"
                    | "releases"
                    | "strategy-sdk"
                    | "study-templates"
                    | "strategy-templates"]
                | ["studies"]
                | ["studies", _]
                | [
                    "studies",
                    _,
                    "seed-runs"
                        | "factor-sets"
                        | "gru-runs"
                        | "gru-combines"
                        | "combine-runs"
                        | "single-factor-benchmark"
                        | "backtest-tasks"
                        | "backtests"
                        | "holdout-backtest-candidates"
                        | "holdout-backtests",
                ]
                | ["studies", _, "factors", _, "cne5"]
                | ["studies", _, "factor-sets", "page"]
                | [
                    "studies",
                    _,
                    "backtests",
                    "experiments" | "compare-targets" | "compare" | "summaries",
                ]
                | ["studies", _, "backtests", "report" | "resolve", _]
                | ["studies", _, "backtest-groups", _]
                | [
                    "studies",
                    _,
                    "seed-runs"
                        | "factor-sets"
                        | "gru-runs"
                        | "gru-combines"
                        | "combine-runs"
                        | "factor-evals"
                        | "factor-corrs"
                        | "backtest-tasks"
                        | "backtests"
                        | "holdout-backtests",
                    _,
                ]
                | ["studies", _, "factor-sets", _, "slices", _]
                | [
                    "studies",
                    _,
                    "backtest-tasks" | "backtests",
                    _,
                    "logs" | "positions" | "trades",
                ]
                | ["studies", _, "backtests", _, "summary" | "export"]
                | ["studies", _, "backtests", _, "export", _, _]
                | ["factors"]
                | ["factors", _]
                | ["factors", _, "curation"]
                | ["curation", "stats"]
                | ["curation", "tasks" | "runs", _]
                | ["mining", "universes" | "benchmarks"]
                | ["strategies"]
                | ["strategies", _]
                | ["strategies", _, "builds", _]
                | ["tasks"]
                | ["tasks", _]
                | ["tasks", _, "events" | "logs"]
                | ["mining-arenas"]
                | ["mining-arenas", _]
                | [
                    "mining-arenas",
                    _,
                    "factors" | "rejections" | "model-stats" | "gru-runs" | "gp-runs" | "imports"
                ]
                | [
                    "mining-arenas",
                    _,
                    "factor-evals" | "gru-runs" | "gp-runs" | "imports",
                    _
                ]
                | ["gru-runs" | "gp-runs"]
                | ["llm-proposals"]
                | ["llm-proposals", _]
        );
        return if read_allowed {
            Ok(())
        } else {
            Err("role is not permitted to read this resource")
        };
    }
    if role == ApiTokenRole::ReadOnly {
        if matches!(
            segments.as_slice(),
            ["studies", _, "factor-score-exports", ..]
        ) {
            return Err("readonly token cannot access factor score exports");
        }
        if matches!(segments.as_slice(), ["studies", _, "data", ..]) {
            return Err("readonly token cannot access study data exports");
        }
        return Err("readonly token cannot perform write operations");
    }
    match (method, segments.as_slice()) {
        (&Method::POST, ["studies", _, "advance"]) => {
            Err("study advance requires admin role (perform in Web console)")
        }
        (
            &Method::POST,
            ["factors", "check"]
            | ["factors" | "studies" | "strategies" | "mining-arenas"]
            | ["curation", "run"]
            | ["tasks", _, "cancel"]
            | ["mining-arenas", _, "factor-evals"]
            | ["mining-arenas", _, "factor-evals", _, "cancel"]
            | ["mining-arenas", _, "imports"]
            | ["mining-arenas", _, "imports", _, "cancel"]
            | ["mining-arenas", _, "llm-proposals"]
            | ["llm-proposals", _, "cancel"]
            | ["mining-arenas", _, "gp-runs"]
            | [
                "mining-arenas",
                _,
                "gp-runs",
                _,
                "pause" | "resume" | "cancel",
            ]
            | [
                "studies",
                _,
                "seed"
                | "factors"
                | "factor-evals"
                | "factor-score-exports"
                | "factor-corrs"
                | "factor-sets"
                | "combine-runs"
                | "gru-runs"
                | "gru-combines"
                | "backtest-tasks"
                | "holdout-evals"
                | "holdout-backtests",
            ]
            | ["studies", _, "data", "market-stats"]
            | ["studies", _, "data", "market-stats", _, "cancel"]
            | ["studies", _, "seed-runs", _, "cancel" | "retry"]
            | ["studies", _, "factors", _, "cne5"]
            | ["studies", _, "factors", "cne5-backfill"]
            | ["studies", _, "factors", "attach-from-arenas"]
            | ["studies", _, "factor-sets", "preview" | "import"]
            | [
                "studies",
                _,
                "factor-sets",
                _,
                "accept" | "cancel" | "retry",
            ]
            | ["studies", _, "combine-runs", "dry-run"]
            | [
                "studies",
                _,
                "combine-runs"
                | "gru-runs"
                | "gru-combines"
                | "backtest-tasks"
                | "factor-evals"
                | "factor-score-exports"
                | "factor-corrs",
                _,
                "cancel",
            ]
            | ["strategies", _, "compile"],
        )
        | (
            &Method::PUT,
            ["factors" | "studies" | "strategies", _]
            | ["factors", _, "curation-override"]
            | ["studies", _, "factor-sets", _],
        )
        | (
            &Method::PATCH,
            ["studies", _, "backtests", "targets", _, "meta"]
            | ["studies", _, "combine-runs" | "factor-sets", _, "meta"],
        ) => Ok(()),
        _ => denied,
    }
}

impl EnabledAuth {
    pub(crate) fn authenticate_bearer(
        &self,
        headers: &HeaderMap,
    ) -> Option<Result<AuthPrincipal, ()>> {
        let values = headers.get_all(header::AUTHORIZATION);
        let raw = values.iter().map(|v| v.as_bytes().trim_ascii()).find(|v| {
            v.split(u8::is_ascii_whitespace)
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case(b"Bearer"))
        })?;
        let token = raw[6..].trim_ascii();
        if values.iter().count() != 1 || token.is_empty() || !token.iter().all(u8::is_ascii_graphic)
        {
            return Some(Err(()));
        }
        let digest = CtOutput::<Sha256>::new(Sha256::digest(token));
        let mut matched = None;
        for entry in self.api_tokens.iter().filter(|t| t.enabled) {
            if digest == CtOutput::<Sha256>::new(entry.digest.into()) && matched.is_none() {
                matched = Some(entry);
            }
        }
        Some(
            matched
                .map(|entry| AuthPrincipal {
                    subject: entry.name.clone(),
                    role: entry.role,
                    via_token: true,
                    principal_id: Some(principal_id_from_digest(&entry.digest)),
                })
                .ok_or(()),
        )
    }

    pub(crate) fn username(&self) -> &str {
        &self.config.username
    }

    pub(crate) fn client_ip(&self, parts: &Parts) -> IpAddr {
        if self.config.trust_proxy_headers
            && let Some(ip) = header_text(&parts.headers, "x-real-ip")
                .and_then(|value| value.trim().parse().ok())
                .or_else(|| {
                    header_text(&parts.headers, "x-forwarded-for")
                        .and_then(|value| value.split(',').find_map(|s| s.trim().parse().ok()))
                })
        {
            return ip;
        }
        parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map_or(Ipv4Addr::LOCALHOST.into(), |addr| addr.0.ip())
    }

    pub(crate) fn same_origin(&self, headers: &HeaderMap) -> bool {
        let Some(origin) = headers.get(header::ORIGIN) else {
            return true;
        };
        let Ok(uri) = origin.to_str().unwrap_or_default().parse::<Uri>() else {
            return false;
        };
        let name = if self.config.trust_proxy_headers && headers.contains_key("x-forwarded-host") {
            "x-forwarded-host"
        } else {
            "host"
        };
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.path_and_query().is_none_or(|p| p.as_str() == "/")
            && headers.get_all(header::ORIGIN).iter().count() == 1
            && uri
                .authority()
                .zip(header_text(headers, name))
                .is_some_and(|(authority, host)| authority.as_str().eq_ignore_ascii_case(host))
    }

    pub(crate) async fn login(
        self: &Arc<Self>,
        ip: IpAddr,
        username: String,
        password: String,
    ) -> Result<(), LoginError> {
        if self.dummy_hash.is_none() {
            return Err(LoginError::Invalid);
        }
        self.limiter.check(ip, &self.config, None)?;
        let auth = self.clone();
        let permit = self
            .workers
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore stays open");
        self.limiter.check(ip, &self.config, None)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let matches = username == auth.config.username;
            let encoded = if matches {
                &auth.config.password_hash
            } else {
                auth.dummy_hash.as_ref().expect("password login enabled")
            };
            let hash = PasswordHash::new(encoded).expect("validated PHC");
            let success = Argon2::default()
                .verify_password(password.as_bytes(), &hash)
                .is_ok()
                && matches;
            auth.limiter.check(ip, &auth.config, Some(success))?;
            if success {
                Ok(())
            } else {
                Err(LoginError::Invalid)
            }
        })
        .await
        .map_err(LoginError::Worker)?
    }

    fn ttl(&self) -> u64 {
        self.config.session_ttl_days * 86400
    }

    fn mac(&self, payload: &str) -> Signature {
        let mut mac = Signature::new_from_slice(&self.key).expect("HMAC accepts any key length");
        mac.update(payload.as_bytes());
        mac
    }

    fn token(&self, iat: u64) -> String {
        let session = Session {
            u: self.config.username.clone(),
            iat,
            exp: iat + self.ttl(),
        };
        let payload = B64.encode(serde_json::to_vec(&session).expect("serializable session"));
        let signature = B64.encode(self.mac(&payload).finalize().into_bytes());
        format!("{payload}.{signature}")
    }

    pub(crate) fn remaining(&self, headers: &HeaderMap) -> Option<u64> {
        self.dummy_hash.as_ref()?;
        let token = headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|s| s.split(';'))
            .find_map(|s| s.trim().strip_prefix("qsuite_session="))?;
        let (payload, signature) = token.split_once('.')?;
        self.mac(payload)
            .verify_slice(&B64.decode(signature).ok()?)
            .ok()?;
        let session: Session = serde_json::from_slice(&B64.decode(payload).ok()?).ok()?;
        let now = now();
        (session.u == self.config.username && now < session.exp).then(|| session.exp - now)
    }

    pub(crate) fn renew(&self, parts: &Parts, remaining: u64) -> Option<String> {
        (remaining < self.ttl() / 2).then(|| self.cookie(parts, false))
    }

    pub(crate) fn cookie(&self, parts: &Parts, logout: bool) -> String {
        let secure = match self.config.cookie_secure {
            CookieSecureMode::Always => true,
            CookieSecureMode::Never => false,
            CookieSecureMode::Auto => {
                parts.uri.scheme_str() == Some("https")
                    || (self.config.trust_proxy_headers
                        && header_text(&parts.headers, "x-forwarded-proto")
                            .is_some_and(|v| v.eq_ignore_ascii_case("https")))
            }
        };
        let suffix = if secure { "; Secure" } else { "" };
        let (token, age) = if logout {
            (String::new(), 0)
        } else {
            (self.token(now()), self.ttl())
        };
        format!("qsuite_session={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={age}{suffix}")
    }
}

struct AttemptState {
    failures: u32,
    last: Instant,
}

#[derive(Default)]
struct LoginRateLimiter(Mutex<HashMap<IpAddr, AttemptState>>);

impl LoginRateLimiter {
    fn check(
        &self,
        ip: IpAddr,
        config: &AuthConfig,
        success: Option<bool>,
    ) -> Result<(), LoginError> {
        let mut attempts = self.0.lock().expect("login limiter");
        let now = Instant::now();
        let elapsed = |state: &AttemptState| now.duration_since(state.last).as_secs();
        if let Some(state) = attempts.get(&ip) {
            if elapsed(state) >= config.lockout_secs {
                attempts.remove(&ip);
            } else if state.failures >= config.max_failed_attempts {
                return Err(LoginError::Locked(config.lockout_secs - elapsed(state)));
            }
        }
        match success {
            None => return Ok(()),
            Some(true) => {
                attempts.remove(&ip);
                return Ok(());
            }
            Some(false) => (),
        }
        if attempts.len() >= 4096 && !attempts.contains_key(&ip) {
            attempts.retain(|_, s| elapsed(s) < config.lockout_secs);
            if attempts.len() >= 4096
                && let Some((&oldest, _)) = attempts.iter().min_by_key(|(_, s)| s.last)
            {
                attempts.remove(&oldest);
            }
        }
        let state = attempts.entry(ip).or_insert(AttemptState {
            failures: 0,
            last: now,
        });
        state.failures += 1;
        state.last = now;
        if state.failures >= config.max_failed_attempts {
            return Err(LoginError::Locked(config.lockout_secs));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Request;

    fn config() -> AuthConfig {
        AuthConfig {
            username: "admin".into(),
            password_hash: "$argon2id$v=19$m=19456,t=2,p=1$c29tZXNhbHQ$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
            session_secret:Some("test secret".into()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn token_only_config_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg: AuthConfig = toml::from_str(&format!(
            r#"
            [[api_tokens]]
            name = "active"
            role = "readonly"
            token_hash = "sha256:{:x}"
            [[api_tokens]]
            name = "inactive"
            role = "admin"
            token_hash = "sha256:{:x}"
            enabled = false
        "#,
            Sha256::digest(b"good"),
            Sha256::digest(b"disabled")
        ))
        .unwrap();
        assert!(cfg.api_tokens[0].enabled);
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("sha256:"));
        assert_eq!(debug.matches("[REDACTED]").count(), 4);
        let build = |cfg| AuthService::from_config(cfg, dir.path());
        let service = build(cfg.clone()).unwrap();
        let auth = service.enabled().unwrap();
        assert!(matches!(
            auth.login(Ipv4Addr::LOCALHOST.into(), String::new(), String::new())
                .await,
            Err(LoginError::Invalid)
        ));
        let mut headers = HeaderMap::new();
        for value in ["Bearer disabled", "Bearer wrong", "Bearer"] {
            headers.insert(header::AUTHORIZATION, value.parse().unwrap());
            assert_eq!(auth.authenticate_bearer(&headers), Some(Err(())));
        }
        headers.insert(header::AUTHORIZATION, "Basic other".parse().unwrap());
        assert_eq!(auth.authenticate_bearer(&headers), None);
        headers.insert(header::AUTHORIZATION, "Bearer good".parse().unwrap());
        let expected_pid = principal_id_from_digest(&Sha256::digest(b"good").into());
        assert_eq!(
            auth.authenticate_bearer(&headers),
            Some(Ok(AuthPrincipal {
                subject: "active".into(),
                role: ApiTokenRole::ReadOnly,
                via_token: true,
                principal_id: Some(expected_pid),
            }))
        );
        headers.append(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
        assert_eq!(auth.authenticate_bearer(&headers), Some(Err(())));
        for name in [" ", "active", " active "] {
            let mut bad = cfg.clone();
            bad.api_tokens[1].name = name.into();
            assert!(build(bad).is_err());
        }
        for hash in [
            "a".repeat(64),
            format!("sha256:{}", "a".repeat(63)),
            format!("sha256:{}", "A".repeat(64)),
            format!("sha256:{}", "z".repeat(64)),
        ] {
            let mut bad = cfg.clone();
            bad.api_tokens[1].token_hash = hash;
            assert!(build(bad).is_err());
        }
        assert!(
            build(AuthConfig {
                username: "admin".into(),
                ..cfg.clone()
            })
            .is_err()
        );
        assert!(
            build(AuthConfig {
                password_hash: config().password_hash,
                ..cfg
            })
            .is_err()
        );
    }

    #[test]
    fn role_matrix() {
        use ApiTokenRole::*;
        use axum::http::Method;
        for path in [
            "/api/status",
            "/api/workers",
            "/api/workers/w1/metrics",
            "/api/autoscaler",
            "/api/autoscaler/events",
            "/api/alerts",
            "/api/settings/site",
            "/api/settings/mining",
            "/api/settings/pricing-parser",
            "/api/llm/providers",
            "/api/llm/models",
            "/api/pricing/sources",
            "/api/maintenance/events",
            "/api/jobs",
            "/api/jobs/1",
            "/api/jobs/1/conversations",
            "/api/jobs/1/logs",
            "/api/unregistered/route",
        ] {
            for method in [Method::GET, Method::HEAD] {
                assert!(
                    authorize(ReadOnly, &method, path).is_err(),
                    "ReadOnly should be denied {method} {path}"
                );
                assert!(
                    authorize(Research, &method, path).is_err(),
                    "Research should be denied {method} {path}"
                );
                assert_eq!(authorize(Admin, &method, path), Ok(()));
            }
        }
        for path in [
            "/api/auth/me",
            "/api/capabilities",
            "/api/strategy-sdk",
            "/api/study-templates",
            "/api/studies",
            "/api/studies/1",
            "/api/studies/1/factor-sets",
            "/api/studies/1/factor-sets/page",
            "/api/studies/1/factor-sets/1/slices/0",
            "/api/studies/1/gru-runs/2",
            "/api/studies/1/combine-runs",
            "/api/studies/1/factor-evals/fe_1",
            "/api/studies/1/factor-corrs/fc_1",
            "/api/studies/1/backtest-tasks",
            "/api/studies/1/backtest-groups/grp_1",
            "/api/studies/1/backtests/experiments",
            "/api/studies/1/backtests/resolve/my_exp",
            "/api/studies/1/backtests/compare",
            "/api/studies/1/backtests/1/logs",
            "/api/studies/1/backtests/1/summary",
            "/api/studies/1/backtests/report/1",
            "/api/studies/1/backtests/compare-targets",
            "/api/studies/1/backtests/1/export",
            "/api/studies/1/backtests/1/export/positions/0",
            "/api/factors",
            "/api/factors/1/curation",
            "/api/curation/stats",
            "/api/mining/universes",
            "/api/mining/benchmarks",
            "/api/strategies",
            "/api/mining-arenas/1/rejections",
            "/api/mining-arenas/1/gp-runs",
            "/api/mining-arenas/1/gp-runs/42",
            "/api/mining-arenas/1/imports",
            "/api/mining-arenas/1/imports/42",
            "/api/gp-runs",
            "/api/tasks",
            "/api/tasks/1",
            "/api/tasks/1/events",
            "/api/tasks/1/logs",
        ] {
            for method in [Method::GET, Method::HEAD] {
                assert_eq!(authorize(ReadOnly, &method, path), Ok(()), "{path}");
                assert_eq!(authorize(Research, &method, path), Ok(()), "{path}");
                assert_eq!(authorize(Admin, &method, path), Ok(()), "{path}");
            }
        }
        assert!(authorize_create_study(Research, true).is_err());
        assert!(authorize_create_study(Research, false).is_ok());
        assert!(authorize_update_study(Research, None).is_ok());
        assert!(authorize_update_study(Research, Some(StudyStatus::Completed)).is_ok());
        assert!(authorize_update_study(Research, Some(StudyStatus::Voided)).is_ok());
        assert!(authorize_update_study(Research, Some(StudyStatus::Active)).is_err());
        assert!(authorize_update_study(ReadOnly, None).is_err());
        assert!(authorize_update_study(ReadOnly, Some(StudyStatus::Voided)).is_err());
        assert!(authorize_update_study(ReadOnly, Some(StudyStatus::Active)).is_err());
        assert!(authorize_create_study(Admin, true).is_ok());
        assert!(authorize_update_study(Admin, None).is_ok());
        assert!(authorize_update_study(Admin, Some(StudyStatus::Active)).is_ok());
        assert!(authorize_update_study(Admin, Some(StudyStatus::Completed)).is_ok());
        assert!(authorize_update_study(Admin, Some(StudyStatus::Voided)).is_ok());
        for (method, path) in [
            (Method::POST, "/factors/check"),
            (Method::POST, "/factors"),
            (Method::PUT, "/factors/f"),
            (Method::PUT, "/factors/f/curation-override"),
            (Method::POST, "/curation/run"),
            (Method::POST, "/studies"),
            (Method::POST, "/mining-arenas"),
            (Method::PUT, "/studies/t"),
            (Method::POST, "/studies/t/seed"),
            (Method::POST, "/studies/t/seed-runs/r/cancel"),
            (Method::POST, "/studies/t/seed-runs/r/retry"),
            (Method::POST, "/studies/t/factor-evals"),
            (Method::POST, "/studies/t/factor-sets"),
            (Method::POST, "/studies/t/factor-sets/preview"),
            (Method::PUT, "/studies/t/factor-sets/f"),
            (Method::POST, "/studies/t/factor-sets/f/cancel"),
            (Method::POST, "/studies/t/factor-sets/f/retry"),
            (Method::POST, "/studies/t/gru-combines"),
            (Method::POST, "/studies/t/gru-combines/r/cancel"),
            (Method::POST, "/mining-arenas/1/factor-evals"),
            (Method::POST, "/mining-arenas/1/factor-evals/fe_1/cancel"),
            (Method::POST, "/mining-arenas/1/gp-runs"),
            (Method::POST, "/mining-arenas/1/gp-runs/42/pause"),
            (Method::POST, "/mining-arenas/1/gp-runs/42/resume"),
            (Method::POST, "/mining-arenas/1/gp-runs/42/cancel"),
            (Method::POST, "/mining-arenas/1/imports"),
            (Method::POST, "/mining-arenas/1/imports/42/cancel"),
            (Method::POST, "/studies/t/combine-runs"),
            (Method::POST, "/studies/t/combine-runs/dry-run"),
            (Method::PATCH, "/studies/t/combine-runs/1/meta"),
            (Method::POST, "/studies/t/combine-runs/r/cancel"),
            (Method::PATCH, "/studies/t/backtests/targets/exp_1/meta"),
            (Method::PATCH, "/studies/t/factor-sets/1/meta"),
            (Method::POST, "/strategies"),
            (Method::PUT, "/strategies/s"),
            (Method::POST, "/strategies/s/compile"),
            (Method::POST, "/studies/t/backtest-tasks"),
            (Method::POST, "/studies/t/backtest-tasks/r/cancel"),
            (Method::POST, "/studies/t/factor-corrs"),
            (Method::POST, "/studies/t/factor-corrs/fc_1/cancel"),
            (Method::POST, "/tasks/1/cancel"),
        ] {
            assert_eq!(
                authorize(ReadOnly, &method, path),
                Err("readonly token cannot perform write operations")
            );
            assert_eq!(authorize(Research, &method, path), Ok(()), "{path}");
            assert_eq!(
                authorize(Research, &method, &format!("/api{path}/")),
                Ok(())
            );
            assert_eq!(authorize(Admin, &method, path), Ok(()));
            assert!(authorize(Research, &Method::DELETE, path).is_err());
        }
        for (method, path) in [
            (Method::POST, "/studies/t/factor-score-exports"),
            (Method::POST, "/studies/t/factor-score-exports/fse_1/cancel"),
            (Method::GET, "/studies/t/factor-score-exports/fse_1"),
            (
                Method::GET,
                "/studies/t/factor-score-exports/fse_1/chunks/0",
            ),
        ] {
            assert_eq!(
                authorize(ReadOnly, &method, path),
                Err("readonly token cannot access factor score exports")
            );
            assert_eq!(authorize(Research, &method, path), Ok(()), "{path}");
            assert_eq!(
                authorize(Research, &method, &format!("/api{path}/")),
                Ok(())
            );
            assert_eq!(authorize(Admin, &method, path), Ok(()));
            assert!(authorize(Research, &Method::DELETE, path).is_err());
        }
        assert_eq!(
            authorize(Research, &Method::POST, "/api/studies/t/advance/"),
            Err("study advance requires admin role (perform in Web console)")
        );
        for path in ["/studies/t/holdout-evals", "/studies/t/holdout-backtests"] {
            assert!(authorize(ReadOnly, &Method::POST, path).is_err());
            assert_eq!(authorize(Research, &Method::POST, path), Ok(()), "{path}");
            assert_eq!(
                authorize(Research, &Method::POST, &format!("/api{path}")),
                Ok(())
            );
            assert_eq!(authorize(Admin, &Method::POST, path), Ok(()));
        }
        for path in [
            "/studies/t/holdout-backtest-candidates",
            "/studies/t/holdout-backtests",
            "/studies/t/holdout-backtests/7",
        ] {
            assert_eq!(authorize(ReadOnly, &Method::GET, path), Ok(()), "{path}");
            assert_eq!(authorize(Research, &Method::GET, path), Ok(()), "{path}");
            assert_eq!(authorize(Admin, &Method::GET, path), Ok(()), "{path}");
        }
        for path in [
            "/api/settings/site",
            "/api/settings/mining",
            "/api/autoscaler/settings",
            "/api/mining-arenas/1",
            "/api/mining-arenas/1/factors/1",
        ] {
            assert!(authorize(Research, &Method::PUT, path).is_err());
        }
        for path in [
            "/",
            "/api",
            "/studies/t/set-default",
            "/jobs",
            "/jobs/1",
            "/settings/site",
            "/llm/a",
            "/pricing/a",
            "/workers/a",
            "/autoscaler/a",
            "/maintenance/a",
            "/tasks/1/pause",
            "/tasks/1/resume",
            "/tasks/1/retry",
            "/studies//seed",
            "/studies/t/seed/more",
            "/apistudies",
            "/strategies/a",
            "/studies/t/combine-runs/r/retry",
        ] {
            assert_eq!(
                authorize(Research, &Method::POST, path),
                Err("role 'research' is not permitted for this operation"),
                "{path}"
            );
            assert_eq!(authorize(Admin, &Method::DELETE, path), Ok(()));
        }
        for path in [
            "/api/studies/t/meta",
            "/api/studies/t/backtests/1/meta",
            "/api/studies/t/combine-runs/1",
            "/api/settings/site",
            "/api/workers/1/meta",
        ] {
            assert_eq!(
                authorize(Research, &Method::PATCH, path),
                Err("role 'research' is not permitted for this operation"),
                "PATCH {path}"
            );
            assert_eq!(
                authorize(ReadOnly, &Method::PATCH, path),
                Err("readonly token cannot perform write operations"),
                "ReadOnly PATCH {path}"
            );
            assert_eq!(authorize(Admin, &Method::PATCH, path), Ok(()));
        }
        for path in [
            "/api/studies/t/backtests/1",
            "/api/studies/t/factor-sets/1",
            "/api/strategies/s",
        ] {
            assert_eq!(
                authorize(Research, &Method::DELETE, path),
                Err("role 'research' is not permitted for this operation"),
                "DELETE {path}"
            );
            assert_eq!(
                authorize(ReadOnly, &Method::DELETE, path),
                Err("readonly token cannot perform write operations"),
                "ReadOnly DELETE {path}"
            );
            assert_eq!(authorize(Admin, &Method::DELETE, path), Ok(()));
        }
        for method in [Method::GET, Method::POST] {
            assert_eq!(
                authorize(ReadOnly, &method, "studies/t/seed"),
                Err("readonly token is not permitted for this operation")
            );
            assert_eq!(
                authorize(Research, &method, "studies/t/seed"),
                Err("role 'research' is not permitted for this operation")
            );
            assert_eq!(authorize(Admin, &method, "studies/t/seed"), Ok(()));
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RoleAccess {
        ReadAll,
        ResearchOnly,
        AdminOnly,
    }

    #[derive(Clone, Copy, Debug)]
    enum RoutePolicy {
        Uniform(RoleAccess),
        PerAction(&'static [(&'static str, RoleAccess)]),
    }

    fn skip_rust_char_literal(src: &str, i: usize) -> Option<usize> {
        let bytes = src.as_bytes();
        if bytes.get(i) != Some(&b'\'') {
            return None;
        }
        let rest = &src[i + 1..];
        let mut chars = rest.chars();
        let first = chars.next()?;
        if first == '\'' || first == '\n' || first == '\r' {
            return None;
        }
        if first == '\\' {
            let esc = chars.next()?;
            let mut end = i + 1 + 1 + esc.len_utf8();
            if esc == 'x' {
                end += 2;
            } else if esc == 'u' && bytes.get(end) == Some(&b'{') {
                while end < bytes.len() && bytes[end] != b'}' {
                    end += 1;
                }
                if bytes.get(end) == Some(&b'}') {
                    end += 1;
                }
            }
            if bytes.get(end) == Some(&b'\'') {
                return Some(end + 1);
            }
            return None;
        }
        let end = i + 1 + first.len_utf8();
        if bytes.get(end) == Some(&b'\'') {
            Some(end + 1)
        } else {
            None
        }
    }

    fn skip_rust_string_literal(src: &str, i: usize) -> usize {
        let bytes = src.as_bytes();
        let mut pos = i + 1;
        while pos < bytes.len() {
            if bytes[pos] == b'\\' {
                pos += 1;
                if pos < bytes.len() {
                    pos += src[pos..].chars().next().map_or(1, char::len_utf8);
                }
                continue;
            }
            if bytes[pos] == b'"' {
                pos += 1;
                break;
            }
            pos += src[pos..].chars().next().map_or(1, char::len_utf8);
        }
        pos
    }

    fn strip_rust_comments_and_tests(src: &str) -> String {
        let src = src.split("#[cfg(test)]").next().unwrap_or(src);
        let bytes = src.as_bytes();
        let mut out = String::with_capacity(src.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }
            if bytes[i] == b'"' {
                let start = i;
                i = skip_rust_string_literal(src, i);
                out.push_str(&src[start..i]);
                continue;
            }
            if let Some(end) = skip_rust_char_literal(src, i) {
                out.push_str(&src[i..end]);
                i = end;
                continue;
            }
            let ch = src[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
        out
    }

    fn extract_routes(src: &str) -> std::collections::BTreeSet<(String, String)> {
        let mut routes = std::collections::BTreeSet::new();
        let bytes = src.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                i = skip_rust_string_literal(src, i);
                continue;
            }
            if let Some(end) = skip_rust_char_literal(src, i) {
                i = end;
                continue;
            }
            if src[i..].starts_with(".route") {
                let mut j = i + ".route".len();
                let prev_ok =
                    i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if prev_ok && j < bytes.len() && bytes[j] == b'(' {
                    j += 1;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    assert_eq!(
                        bytes.get(j),
                        Some(&b'"'),
                        "expected string literal path in .route(): {}",
                        &src[i..src.len().min(i + 80)]
                    );
                    let path_start = j + 1;
                    let mut path_end = path_start;
                    while path_end < bytes.len() && bytes[path_end] != b'"' {
                        path_end += src[path_end..].chars().next().map_or(1, char::len_utf8);
                    }
                    let route_path = src[path_start..path_end].to_owned();
                    let mut k = path_end + 1;
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    assert_eq!(
                        bytes.get(k),
                        Some(&b','),
                        "expected comma after route path {route_path}"
                    );
                    k += 1;
                    let expr_start = k;
                    let mut depth = 1usize;
                    while k < bytes.len() && depth > 0 {
                        if bytes[k] == b'"' {
                            k = skip_rust_string_literal(src, k);
                            continue;
                        }
                        if let Some(end) = skip_rust_char_literal(src, k) {
                            k = end;
                            continue;
                        }
                        if bytes[k] == b'(' {
                            depth += 1;
                        } else if bytes[k] == b')' {
                            depth -= 1;
                        }
                        if depth > 0 {
                            k += src[k..].chars().next().map_or(1, char::len_utf8);
                        }
                    }
                    assert_eq!(depth, 0, "unclosed .route() for {route_path}");
                    let expr = &src[expr_start..k];
                    let methods = extract_route_methods(expr, &route_path);
                    assert!(
                        !methods.is_empty(),
                        "no HTTP methods found for route {route_path} ({expr})"
                    );
                    for method in methods {
                        routes.insert((method.to_owned(), route_path.clone()));
                    }
                    i = k + 1;
                    continue;
                }
            }
            i += src[i..].chars().next().map_or(1, char::len_utf8);
        }
        routes
    }

    fn extract_route_methods(expr: &str, route_path: &str) -> Vec<&'static str> {
        let bytes = expr.as_bytes();
        let mut methods = Vec::new();
        let mut depth = 0usize;
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                i = skip_rust_string_literal(expr, i);
                continue;
            }
            if let Some(end) = skip_rust_char_literal(expr, i) {
                i = end;
                continue;
            }
            if bytes[i] == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if bytes[i] == b')' {
                depth = depth.saturating_sub(1);
                i += 1;
                continue;
            }
            if depth == 0 && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let ident = &expr[start..i];
                let mut look = i;
                while look < bytes.len() && bytes[look].is_ascii_whitespace() {
                    look += 1;
                }
                if look < bytes.len() && bytes[look] == b'(' {
                    let method = match ident {
                        "get" => "GET",
                        "post" => "POST",
                        "put" => "PUT",
                        "patch" => "PATCH",
                        "delete" => "DELETE",
                        other => panic!(
                            "unknown axum method combinator `{other}` on route {route_path}: {expr}"
                        ),
                    };
                    methods.push(method);
                }
                continue;
            }
            i += expr[i..].chars().next().map_or(1, char::len_utf8);
        }
        methods
    }

    fn materialize_route(template: &str, action_override: Option<&str>) -> String {
        let mut out = String::with_capacity(template.len());
        let mut rest = template;
        while let Some(open) = rest.find('{') {
            out.push_str(&rest[..open]);
            let close = rest[open..].find('}').expect("closing brace") + open;
            let param = &rest[open + 1..close];
            let sample = match param {
                "action" => action_override.expect("action override required"),
                "exp_target" => "exp_1",
                "group_id" => "grp_1",
                "eval_id" => "fe_1",
                "export_id" => "fse_1",
                "corr_id" => "fc_1",
                "job_id" => "ms_1",
                "kind" => "positions",
                "part" => "0",
                _ => "1",
            };
            out.push_str(sample);
            rest = &rest[close + 1..];
        }
        out.push_str(rest);
        format!("/api{out}")
    }

    #[test]
    fn all_protected_http_routes_have_explicit_rbac_policy() {
        use ApiTokenRole::*;
        use RoutePolicy::{PerAction, Uniform};
        use axum::http::Method;
        use std::collections::BTreeSet;

        const PUBLIC_ROUTES: &[(&str, &str)] = &[
            ("GET", "/health"),
            ("GET", "/auth/me"),
            ("POST", "/auth/login"),
            ("POST", "/auth/logout"),
        ];

        const PROTECTED_ROUTES: &[(&str, &str, RoutePolicy)] = &[
            // --- http.rs ---
            (
                "GET",
                "/studies/{target}/gru-combines",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/gru-combines",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/gru-combines/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/gru-combines/{run_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            ("GET", "/capabilities", Uniform(RoleAccess::ReadAll)),
            ("GET", "/strategy-sdk", Uniform(RoleAccess::ReadAll)),
            ("POST", "/factors/check", Uniform(RoleAccess::ResearchOnly)),
            (
                "POST",
                "/studies/{target}/factor-evals",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-evals/{eval_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/factor-evals/{eval_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-score-exports",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-score-exports/{export_id}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-score-exports/{export_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-score-exports/{export_id}/chunks/{part}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-corrs",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-corrs/{corr_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/factor-corrs/{corr_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            ("GET", "/mining/universes", Uniform(RoleAccess::ReadAll)),
            ("GET", "/mining/benchmarks", Uniform(RoleAccess::ReadAll)),
            // --- backtests.rs ---
            (
                "GET",
                "/studies/{target}/backtest-tasks",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/backtest-tasks",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/backtest-tasks/{task_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/backtest-tasks/{task_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/backtest-tasks/{task_id}/logs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtest-groups/{group_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/experiments",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/resolve/{exp_target}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/report/{exp_target}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/compare-targets",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PATCH",
                "/studies/{target}/backtests/targets/{exp_target}/meta",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}/summary",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/compare",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/summaries",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "DELETE",
                "/studies/{target}/backtests/{run_id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}/trades",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}/logs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}/export",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/backtests/{run_id}/export/{kind}/{part}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/holdout-backtest-candidates",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/holdout-backtests",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/holdout-backtests",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/holdout-backtests/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            // --- combine.rs ---
            (
                "GET",
                "/studies/{target}/combine-runs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/combine-runs",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/combine-runs/dry-run",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/combine-runs/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PATCH",
                "/studies/{target}/combine-runs/{run_id}/meta",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/combine-runs/{run_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            // --- control.rs ---
            ("GET", "/tasks", Uniform(RoleAccess::ReadAll)),
            ("GET", "/tasks/{id}", Uniform(RoleAccess::ReadAll)),
            ("GET", "/tasks/{id}/events", Uniform(RoleAccess::ReadAll)),
            ("GET", "/tasks/{id}/logs", Uniform(RoleAccess::ReadAll)),
            (
                "POST",
                "/tasks/{id}/{action}",
                PerAction(&[
                    ("cancel", RoleAccess::ResearchOnly),
                    ("pause", RoleAccess::AdminOnly),
                    ("resume", RoleAccess::AdminOnly),
                    ("retry", RoleAccess::AdminOnly),
                ]),
            ),
            (
                "PUT",
                "/tasks/{id}/{action}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "GET",
                "/workers/{id}/metrics",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/autoscaler/events", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/alerts", Uniform(RoleAccess::AdminOnly)),
            // --- curation.rs ---
            ("GET", "/curation/stats", Uniform(RoleAccess::ReadAll)),
            ("POST", "/curation/run", Uniform(RoleAccess::ResearchOnly)),
            ("GET", "/curation/tasks/{id}", Uniform(RoleAccess::ReadAll)),
            ("GET", "/curation/runs/{id}", Uniform(RoleAccess::ReadAll)),
            (
                "GET",
                "/factors/{target}/curation",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PUT",
                "/factors/{target}/curation-override",
                Uniform(RoleAccess::ResearchOnly),
            ),
            // --- data.rs ---
            (
                "GET",
                "/studies/{target}/data/index",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/data/market-stats",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/data/market-stats/{job_id}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/data/market-stats/{job_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/data/market-stats/{job_id}/chunks/{part}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            // --- factors.rs ---
            (
                "GET",
                "/studies/{target}/factors/{id}/cne5",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/factors/{id}/cne5",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factors/cne5-backfill",
                Uniform(RoleAccess::ResearchOnly),
            ),
            ("GET", "/factors", Uniform(RoleAccess::ReadAll)),
            ("POST", "/factors", Uniform(RoleAccess::ResearchOnly)),
            ("GET", "/factors/{target}", Uniform(RoleAccess::ReadAll)),
            (
                "PUT",
                "/factors/{target}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factors",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factors/attach-from-arenas",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-sets",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/factor-sets",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-sets/page",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/factor-sets/preview",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-sets/import",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-sets/{set_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/factor-sets/{set_id}/retry",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "PATCH",
                "/studies/{target}/factor-sets/{set_id}/meta",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/factor-sets/{set_id}/slices/{slice_seq}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/factor-sets/{set_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PUT",
                "/studies/{target}/factor-sets/{set_id}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "DELETE",
                "/studies/{target}/factor-sets/{set_id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            // --- llm_proposals.rs ---
            (
                "POST",
                "/mining-arenas/{target}/llm-proposals",
                Uniform(RoleAccess::ResearchOnly),
            ),
            ("GET", "/llm-proposals", Uniform(RoleAccess::ReadAll)),
            ("GET", "/llm-proposals/{id}", Uniform(RoleAccess::ReadAll)),
            (
                "POST",
                "/llm-proposals/{id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/llm-proposals/{id}/approve",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/llm-proposals/{id}/reject",
                Uniform(RoleAccess::AdminOnly),
            ),
            // --- mining.rs ---
            ("GET", "/jobs", Uniform(RoleAccess::AdminOnly)),
            ("POST", "/jobs", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/jobs/{id}", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/jobs/{id}/metrics", Uniform(RoleAccess::AdminOnly)),
            (
                "GET",
                "/jobs/{id}/conversations",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "PUT",
                "/jobs/{id}/cost-policy",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("POST", "/jobs/{id}/cancel", Uniform(RoleAccess::AdminOnly)),
            ("POST", "/jobs/{id}/retry", Uniform(RoleAccess::AdminOnly)),
            (
                "POST",
                "/jobs/{id}/reconcile-llm-request",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/jobs/{id}/logs", Uniform(RoleAccess::AdminOnly)),
            // --- mining_arenas.rs ---
            ("GET", "/mining-arenas", Uniform(RoleAccess::ReadAll)),
            ("POST", "/mining-arenas", Uniform(RoleAccess::ResearchOnly)),
            (
                "GET",
                "/mining-arenas/{target}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PUT",
                "/mining-arenas/{target}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/factors",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/mining-arenas/{target}/rejections",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "PUT",
                "/mining-arenas/{target}/factors/{factor}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/model-stats",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/factor-evals",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/factor-evals/{eval_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/factor-evals/{eval_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/gru-runs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gru-runs",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/gru-runs/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gru-runs/{run_id}/cancel",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/gru-runs", Uniform(RoleAccess::ReadAll)),
            ("GET", "/gp-runs", Uniform(RoleAccess::ReadAll)),
            (
                "GET",
                "/mining-arenas/{target}/gp-runs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gp-runs",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/gp-runs/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gp-runs/{run_id}/pause",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gp-runs/{run_id}/resume",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/mining-arenas/{target}/gp-runs/{run_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/imports",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/imports",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/mining-arenas/{target}/imports/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/mining-arenas/{target}/imports/{run_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            // --- settings.rs ---
            ("GET", "/status", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/settings/mining", Uniform(RoleAccess::AdminOnly)),
            ("PUT", "/settings/mining", Uniform(RoleAccess::AdminOnly)),
            (
                "GET",
                "/settings/pricing-parser",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "PUT",
                "/settings/pricing-parser",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/settings/site", Uniform(RoleAccess::AdminOnly)),
            ("PUT", "/settings/site", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/llm/providers", Uniform(RoleAccess::AdminOnly)),
            ("POST", "/llm/providers", Uniform(RoleAccess::AdminOnly)),
            ("PUT", "/llm/providers/{id}", Uniform(RoleAccess::AdminOnly)),
            (
                "DELETE",
                "/llm/providers/{id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/pricing/sources", Uniform(RoleAccess::AdminOnly)),
            ("POST", "/pricing/sources", Uniform(RoleAccess::AdminOnly)),
            (
                "GET",
                "/pricing/sources/{id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "PUT",
                "/pricing/sources/{id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "DELETE",
                "/pricing/sources/{id}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/pricing/sources/{id}/sync",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/llm/models", Uniform(RoleAccess::AdminOnly)),
            ("POST", "/llm/models", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/llm/models/{id}", Uniform(RoleAccess::AdminOnly)),
            ("PUT", "/llm/models/{id}", Uniform(RoleAccess::AdminOnly)),
            ("DELETE", "/llm/models/{id}", Uniform(RoleAccess::AdminOnly)),
            ("GET", "/maintenance/events", Uniform(RoleAccess::AdminOnly)),
            (
                "POST",
                "/maintenance/events/{id}/approve",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/maintenance/events/{id}/reject",
                Uniform(RoleAccess::AdminOnly),
            ),
            // --- strategies.rs ---
            ("GET", "/strategy-templates", Uniform(RoleAccess::ReadAll)),
            ("GET", "/strategies", Uniform(RoleAccess::ReadAll)),
            ("POST", "/strategies", Uniform(RoleAccess::ResearchOnly)),
            ("GET", "/strategies/{target}", Uniform(RoleAccess::ReadAll)),
            (
                "PUT",
                "/strategies/{target}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "DELETE",
                "/strategies/{target}",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/strategies/{target}/compile",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/strategies/{target}/builds/{build_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            // --- studies.rs ---
            ("GET", "/study-templates", Uniform(RoleAccess::ReadAll)),
            ("GET", "/studies", Uniform(RoleAccess::ReadAll)),
            ("POST", "/studies", Uniform(RoleAccess::ResearchOnly)),
            ("GET", "/studies/{target}", Uniform(RoleAccess::ReadAll)),
            (
                "PUT",
                "/studies/{target}",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/set-default",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/studies/{target}/advance",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/studies/{target}/holdout-evals",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/seed",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/seed-runs",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "GET",
                "/studies/{target}/seed-runs/{run_id}",
                Uniform(RoleAccess::ReadAll),
            ),
            (
                "POST",
                "/studies/{target}/seed-runs/{run_id}/cancel",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "POST",
                "/studies/{target}/seed-runs/{run_id}/retry",
                Uniform(RoleAccess::ResearchOnly),
            ),
            (
                "GET",
                "/studies/{target}/single-factor-benchmark",
                Uniform(RoleAccess::ReadAll),
            ),
            // --- releases.rs ---
            ("GET", "/releases", Uniform(RoleAccess::ReadAll)),
            // --- workers.rs ---
            ("GET", "/workers", Uniform(RoleAccess::AdminOnly)),
            (
                "POST",
                "/workers/{id}/{action}",
                Uniform(RoleAccess::AdminOnly),
            ),
            ("GET", "/autoscaler", Uniform(RoleAccess::AdminOnly)),
            (
                "PUT",
                "/autoscaler/settings",
                Uniform(RoleAccess::AdminOnly),
            ),
            (
                "POST",
                "/autoscaler/release-all",
                Uniform(RoleAccess::AdminOnly),
            ),
        ];

        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let http_rs = strip_rust_comments_and_tests(
            &fs::read_to_string(manifest_dir.join("src/http.rs")).unwrap(),
        );
        let marker = ".layer(middleware::from_fn_with_state(auth.clone(), protect))";
        let (before_protect, after_protect) = http_rs
            .split_once(marker)
            .expect("protect middleware marker in http.rs");
        let public_found = extract_routes(after_protect);
        let public_expected: BTreeSet<(String, String)> = PUBLIC_ROUTES
            .iter()
            .map(|(m, p)| ((*m).to_owned(), (*p).to_owned()))
            .collect();
        assert_eq!(public_found, public_expected, "public route set drifted");

        let mut discovered = extract_routes(before_protect);
        let mut module_paths: Vec<_> = fs::read_dir(manifest_dir.join("src/http"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().and_then(|e| e.to_str()) == Some("rs"))
            .collect();
        module_paths.sort();
        for path in module_paths {
            let src = strip_rust_comments_and_tests(&fs::read_to_string(&path).unwrap());
            discovered.extend(extract_routes(&src));
        }

        let mut declared = BTreeSet::new();
        for &(method, route, _) in PROTECTED_ROUTES {
            assert!(
                declared.insert((method.to_owned(), route.to_owned())),
                "duplicate RBAC policy entry: {method} {route}"
            );
        }
        let unclassified: Vec<_> = discovered.difference(&declared).collect();
        let stale: Vec<_> = declared.difference(&discovered).collect();
        assert!(
            unclassified.is_empty() && stale.is_empty(),
            "RBAC policy table out of sync with router:\n  unclassified: {unclassified:?}\n  stale: {stale:?}"
        );

        for &(method_str, route, policy) in PROTECTED_ROUTES {
            let method = Method::from_bytes(method_str.as_bytes()).unwrap();
            let check = |concrete: &str, access: RoleAccess| {
                let (expect_research, expect_readonly) = match access {
                    RoleAccess::ReadAll => (true, true),
                    RoleAccess::ResearchOnly => (true, false),
                    RoleAccess::AdminOnly => (false, false),
                };
                let methods: Vec<Method> = if method == Method::GET {
                    vec![Method::GET, Method::HEAD]
                } else {
                    vec![method.clone()]
                };
                for m in methods {
                    assert_eq!(
                        authorize(Admin, &m, concrete),
                        Ok(()),
                        "Admin {m} {concrete}"
                    );
                    assert_eq!(
                        authorize(Research, &m, concrete).is_ok(),
                        expect_research,
                        "Research {m} {concrete} (expected ok={expect_research})"
                    );
                    assert_eq!(
                        authorize(ReadOnly, &m, concrete).is_ok(),
                        expect_readonly,
                        "ReadOnly {m} {concrete} (expected ok={expect_readonly})"
                    );
                }
            };
            match policy {
                Uniform(access) => {
                    let concrete = materialize_route(route, Some("drain"));
                    check(&concrete, access);
                }
                PerAction(actions) => {
                    for &(action, access) in actions {
                        let concrete = materialize_route(route, Some(action));
                        check(&concrete, access);
                    }
                }
            }
        }
    }

    #[test]
    fn validates_settings_and_redacts_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config();
        let debug = format!("{cfg:?}");
        assert_eq!(debug.matches("[REDACTED]").count(), 2);
        assert!(!debug.contains("test secret") && !debug.contains("$argon2"));
        for bad in [
            AuthConfig {
                username: "   ".into(),
                ..config()
            },
            AuthConfig {
                session_ttl_days: 0,
                ..config()
            },
            AuthConfig {
                session_ttl_days: 366,
                ..config()
            },
            AuthConfig {
                max_failed_attempts: 0,
                ..config()
            },
            AuthConfig {
                lockout_secs: 0,
                ..config()
            },
        ] {
            assert!(AuthService::from_config(bad, dir.path()).is_err());
        }
        for password_hash in [
            "bad".into(),
            cfg.password_hash.replace("id", "i"),
            cfg.password_hash.replace("t=2", "t=0"),
            cfg.password_hash.replace("v=19", "v=22"),
            "$argon2id$v=19$m=8,t=1,p=1".into(),
        ] {
            assert!(
                AuthService::from_config(
                    AuthConfig {
                        password_hash,
                        ..config()
                    },
                    dir.path()
                )
                .is_err()
            );
        }
        AuthService::from_config(cfg, dir.path()).unwrap();
        let key = dir.path().join("auth_session.key");
        assert!(!key.exists());
        fs::write(key, "broken").unwrap();
        assert!(
            AuthService::from_config(
                AuthConfig {
                    session_secret: Some(String::new()),
                    ..config()
                },
                dir.path()
            )
            .is_err()
        );
    }

    #[test]
    fn expiry_signature_and_renewal() {
        let service = AuthService::from_config(config(), Path::new(".")).unwrap();
        let auth = service.enabled().unwrap();
        let parts = Request::new(()).into_parts().0;
        let remaining = |token: String| {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::COOKIE,
                format!("other=1; qsuite_session={token}").parse().unwrap(),
            );
            auth.remaining(&headers)
        };
        assert!(remaining(auth.token(now() - auth.ttl())).is_none());
        assert!(remaining(format!("{}x", auth.token(now()))).is_none());
        assert!(auth.renew(&parts, auth.ttl() / 2).is_none());
        let old = remaining(auth.token(now() - auth.ttl() + 100)).unwrap();
        assert!(auth.renew(&parts, old).unwrap().contains("Max-Age=2592000"));
    }

    #[test]
    fn secure_modes_and_proxy_trust() {
        let mut parts = Request::builder()
            .header("x-real-ip", "192.0.2.1")
            .header("x-forwarded-for", "invalid, 192.0.2.2, 192.0.2.3")
            .header("x-forwarded-proto", "https")
            .header("x-forwarded-host", "console.test:9090")
            .header("host", "localhost")
            .header("origin", "https://console.test:9090")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let service = |trust_proxy_headers, cookie_secure| {
            AuthService::from_config(
                AuthConfig {
                    trust_proxy_headers,
                    cookie_secure,
                    ..config()
                },
                Path::new("."),
            )
            .unwrap()
        };
        let direct = service(false, CookieSecureMode::Auto);
        let auth = direct.enabled().unwrap();
        assert_eq!(auth.client_ip(&parts), Ipv4Addr::LOCALHOST);
        parts
            .extensions
            .insert(ConnectInfo("192.0.2.4:42".parse::<SocketAddr>().unwrap()));
        assert_eq!(auth.client_ip(&parts).to_string(), "192.0.2.4");
        assert!(!auth.same_origin(&parts.headers));
        assert!(!auth.cookie(&parts, false).contains("Secure"));
        assert!(
            service(false, CookieSecureMode::Always)
                .enabled()
                .unwrap()
                .cookie(&parts, false)
                .contains("Secure")
        );
        let proxied = service(true, CookieSecureMode::Auto);
        let proxy = proxied.enabled().unwrap();
        assert!(proxy.same_origin(&parts.headers));
        assert!(proxy.cookie(&parts, true).ends_with("; Secure"));
        assert_eq!(proxy.client_ip(&parts).to_string(), "192.0.2.1");
        parts.headers.remove("x-real-ip");
        assert_eq!(proxy.client_ip(&parts).to_string(), "192.0.2.2");
        parts.uri = "https://localhost/".parse().unwrap();
        assert!(auth.cookie(&parts, false).contains("Secure"));
        assert!(
            !service(true, CookieSecureMode::Never)
                .enabled()
                .unwrap()
                .cookie(&parts, true)
                .contains("Secure")
        );
    }

    #[test]
    fn limit_expires_and_bounds_memory() {
        let limiter = LoginRateLimiter::default();
        let cfg = AuthConfig {
            max_failed_attempts: 1,
            ..config()
        };
        for n in 0..4097u32 {
            assert!(matches!(
                limiter.check(Ipv4Addr::from(n).into(), &cfg, Some(false)),
                Err(LoginError::Locked(900))
            ));
        }
        let ip = IpAddr::V4(Ipv4Addr::from(4096));
        let mut entries = limiter.0.lock().unwrap();
        assert_eq!(entries.len(), 4096);
        entries.get_mut(&ip).unwrap().last -= std::time::Duration::from_secs(900);
        drop(entries);
        assert!(limiter.check(ip, &cfg, None).is_ok());
    }
}
