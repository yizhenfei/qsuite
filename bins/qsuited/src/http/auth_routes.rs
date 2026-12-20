use super::*;

pub(super) fn auth_response(value: Value, cookie: Option<String>) -> Response {
    let mut response = Json(value).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Some(cookie) = cookie {
        response.headers_mut().insert(
            header::SET_COOKIE,
            cookie.parse().expect("ASCII session cookie"),
        );
    }
    response
}

pub(super) async fn auth_me(State(service): State<AuthService>, parts: Parts) -> Response {
    let Some(auth) = service.enabled() else {
        return auth_response(
            json!({"enabled":false,"authenticated":true,"username":null,"role":"admin","via_token":false}),
            None,
        );
    };
    let (principal, cookie) = match auth.authenticate_bearer(&parts.headers) {
        Some(result) => (result.ok(), None),
        None => match auth.remaining(&parts.headers) {
            Some(remaining) => (
                Some(AuthPrincipal {
                    subject: auth.username().into(),
                    role: ApiTokenRole::Admin,
                    via_token: false,
                    principal_id: None,
                }),
                auth.renew(&parts, remaining),
            ),
            None => (None, None),
        },
    };
    auth_response(
        json!({
            "enabled":true,
            "authenticated":principal.is_some(),
            "username":principal.as_ref().map(|p| &p.subject),
            "role":principal.as_ref().map(|p| p.role.as_str()),
            "via_token":principal.is_some_and(|p| p.via_token),
        }),
        cookie,
    )
}

#[derive(Deserialize)]
pub(super) struct Credentials {
    username: String,
    password: String,
}

pub(super) async fn login(
    State(service): State<AuthService>,
    parts: Parts,
    body: Result<ApiJson<Credentials>, ApiError>,
) -> Result<Response, ApiError> {
    let Some(auth) = service.enabled() else {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "auth_disabled",
            "authentication disabled".into(),
        ));
    };
    if !auth.same_origin(&parts.headers) {
        return Err(forbidden());
    }

    let ip = auth.client_ip(&parts);
    let ApiJson(credentials) = body?;
    match auth
        .login(ip, credentials.username, credentials.password)
        .await
    {
        Ok(()) => Ok(auth_response(
            json!({"authenticated":true,"username":auth.username()}),
            Some(auth.cookie(&parts, false)),
        )),
        Err(LoginError::Invalid) => Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "用户名或密码错误".into(),
        )),
        Err(LoginError::Locked(seconds)) => {
            let error = json!({
                "code": "rate_limited",
                "message": "登录失败次数过多",
                "retry_after_secs": seconds
            });
            Ok((
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, seconds.to_string())],
                Json(json!({"error": error})),
            )
                .into_response())
        }
        Err(LoginError::Worker(error)) => {
            Err(ApiError::internal(error, "password verification failed"))
        }
    }
}

pub(super) async fn logout(
    State(service): State<AuthService>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let cookie = if let Some(auth) = service.enabled() {
        if !auth.same_origin(&parts.headers) {
            return Err(forbidden());
        }
        Some(auth.cookie(&parts, true))
    } else {
        None
    };
    Ok(auth_response(json!({"authenticated":false}), cookie))
}
