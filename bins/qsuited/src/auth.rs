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
use qsuite_storage::config::{AuthConfig, CookieSecureMode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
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

pub(crate) struct EnabledAuth {
    config: AuthConfig,
    dummy_hash: String,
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
        if config.username.trim().is_empty() {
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
        let dummy_hash = dummy_hash(&config.password_hash)?;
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

impl EnabledAuth {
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
                &auth.dummy_hash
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
