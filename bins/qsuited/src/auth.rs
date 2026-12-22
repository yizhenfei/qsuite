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
    has_status: bool,
) -> Result<(), &'static str> {
    if has_status && role != ApiTokenRole::Admin {
        return Err("changing study status requires admin role (perform in Web console)");
    }
    Ok(())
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
    let normalized = path
        .strip_prefix("/api/")
        .or_else(|| path.strip_prefix('/'))
        .unwrap_or(path);
    let segments: Vec<_> = normalized.trim_end_matches('/').split('/').collect();
    if segments.contains(&"") {
        return Err(if role == ApiTokenRole::ReadOnly {
            "readonly token is not permitted for this operation"
        } else {
            "role 'research' is not permitted for this operation"
        });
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
                | ["capabilities" | "strategy-sdk" | "study-templates" | "strategy-templates"]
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
                | ["studies", _, "factor-sets", "page"]
                | ["studies", _, "backtests", "summaries"]
                | ["studies", _, "backtests", "report", _]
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
                | ["tasks", _, "events"]
                | ["mining-arenas"]
                | ["mining-arenas", _]
                | [
                    "mining-arenas",
                    _,
                    "factors" | "rejections" | "model-stats" | "gru-runs" | "gp-runs"
                ]
                | [
                    "mining-arenas",
                    _,
                    "factor-evals" | "gru-runs" | "gp-runs",
                    _
                ]
                | ["gru-runs" | "gp-runs"]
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
    let denied = Err("role 'research' is not permitted for this operation");
    let Some(path) = path
        .strip_prefix("/api/")
        .or_else(|| path.strip_prefix('/'))
    else {
        return denied;
    };
    let segments: Vec<_> = path.trim_end_matches('/').split('/').collect();
    if segments.contains(&"") {
        return denied;
    }
    match (method, segments.as_slice()) {
        (&Method::POST, ["studies", _, "advance"]) => {
            Err("study advance requires admin role (perform in Web console)")
        }
        (
            &Method::POST,
            ["factors", "check"]
            | ["factors" | "studies" | "strategies"]
            | ["curation", "run"]
            | ["tasks", _, "cancel"]
            | ["mining-arenas", _, "factor-evals"]
            | ["mining-arenas", _, "factor-evals", _, "cancel"]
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
            | ["studies", _, "factor-sets", "preview"]
            | [
                "studies",
                _,
                "factor-sets",
                _,
                "accept" | "cancel" | "retry",
            ]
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
            "/api/studies/1/gru-runs/2",
            "/api/studies/1/combine-runs",
            "/api/studies/1/factor-evals/fe_1",
            "/api/studies/1/factor-corrs/fc_1",
            "/api/studies/1/backtest-tasks",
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
            "/api/gp-runs",
            "/api/tasks",
            "/api/tasks/1",
            "/api/tasks/1/events",
        ] {
            for method in [Method::GET, Method::HEAD] {
                assert_eq!(authorize(ReadOnly, &method, path), Ok(()), "{path}");
                assert_eq!(authorize(Research, &method, path), Ok(()), "{path}");
                assert_eq!(authorize(Admin, &method, path), Ok(()), "{path}");
            }
        }
        assert!(authorize_create_study(Research, true).is_err());
        assert!(authorize_create_study(Research, false).is_ok());
        assert!(authorize_update_study(Research, true).is_err());
        assert!(authorize_update_study(Research, false).is_ok());
        assert!(authorize_create_study(Admin, true).is_ok());
        assert!(authorize_update_study(Admin, true).is_ok());
        for (method, path) in [
            (Method::POST, "/factors/check"),
            (Method::POST, "/factors"),
            (Method::PUT, "/factors/f"),
            (Method::PUT, "/factors/f/curation-override"),
            (Method::POST, "/curation/run"),
            (Method::POST, "/studies"),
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
            (Method::POST, "/studies/t/combine-runs"),
            (Method::POST, "/studies/t/combine-runs/r/cancel"),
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
