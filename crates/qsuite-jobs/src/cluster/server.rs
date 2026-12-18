use super::*;
use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, Path as Param, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use hyper_util::rt::TokioIo;
use qsuite_store::Manifest;
use qsuite_worker_proto::ws::{WebSocket, WsMessage, WsRole, websocket_accept};
use std::{
    io,
    path::{Component, Path},
    time::SystemTime,
};
use tokio::{fs, net::TcpListener, time::timeout};
use tokio_util::io::ReaderStream;

#[derive(Default)]
struct Catalog {
    version: Option<(SystemTime, u64)>,
    paths: HashMap<String, PathBuf>,
}
impl Catalog {
    async fn read(&mut self, file: &Path) -> io::Result<()> {
        let manifest: Manifest = serde_json::from_slice(&fs::read(file).await?)?;
        manifest.validate_header().map_err(io::Error::other)?;
        for (rel, _, sha) in manifest.referenced_files() {
            let path = Path::new(rel);
            if path.components().all(|c| matches!(c, Component::Normal(_)))
                && path.extension().is_some_and(|e| e == "parquet")
            {
                self.paths.insert(sha.to_ascii_lowercase(), path.into());
            }
        }
        Ok(())
    }
    async fn resolve(&mut self, root: &Path, sha: &str) -> io::Result<PathBuf> {
        let current = root.join("manifest.json");
        let meta = fs::metadata(&current).await?;
        let version = (meta.modified()?, meta.len());
        if self.version != Some(version) {
            let mut new = Self::default();
            if let Ok(mut history) = fs::read_dir(root.join("manifest.history")).await {
                while let Some(entry) = history.next_entry().await? {
                    if entry.path().extension().is_some_and(|e| e == "json")
                        && entry.file_type().await?.is_file()
                    {
                        let _ = new.read(&entry.path()).await;
                    }
                }
            }
            new.read(&current).await?;
            new.version = Some(version);
            *self = new;
        }
        self.paths
            .get(&sha.to_ascii_lowercase())
            .map(|p| root.join(p))
            .ok_or(io::ErrorKind::NotFound.into())
    }
}
#[derive(Clone)]
struct App {
    cluster: Arc<WorkerCluster>,
    catalog: Arc<tokio::sync::Mutex<Catalog>>,
}

impl WorkerCluster {
    pub(crate) async fn serve(self: &Arc<Self>) -> io::Result<JoinSet<io::Result<()>>> {
        self.closing.send_replace(false);
        let local = TcpListener::bind("127.0.0.1:0").await?;
        let mut listeners = vec![local];
        if let Some(addr) = self.server.bind {
            listeners.push(TcpListener::bind(addr).await?);
        }
        let mut tasks = JoinSet::new();
        let state = App {
            cluster: self.clone(),
            catalog: Default::default(),
        };
        let router = Router::new()
            .route("/internal/v1/ws", get(upgrade))
            .route("/internal/v1/cas/manifest", get(manifest))
            .route("/internal/v1/cas/blobs/{sha}", get(blob))
            .layer(middleware::from_fn_with_state(state.clone(), guard))
            .with_state(state);
        for (i, listener) in listeners.into_iter().enumerate() {
            let addr = listener.local_addr()?;
            if i == 0 {
                *self.local_addr.lock().unwrap() = Some(addr)
            } else {
                *self.remote_addr.lock().unwrap() = Some(addr)
            }
            let service = router
                .clone()
                .into_make_service_with_connect_info::<SocketAddr>();
            tasks.spawn(async move { axum::serve(listener, service).await });
        }
        self.serving.store(true, Ordering::Release);
        Ok(tasks)
    }
}
async fn guard(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or("");
    let kind = if peer.ip().is_loopback() && verify_auth_token(&app.cluster.token, token) {
        WorkerKind::Local
    } else if app
        .cluster
        .server
        .auth_token
        .as_ref()
        .is_some_and(|t| verify_auth_token(t, token))
    {
        WorkerKind::Remote
    } else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    if headers
        .get("X-QSuite-Build-Id")
        .and_then(|h| h.to_str().ok())
        != Some(QSUITE_BUILD_ID)
    {
        return (StatusCode::UPGRADE_REQUIRED, "qworker build mismatch").into_response();
    }
    req.extensions_mut().insert(kind);
    next.run(req).await
}
async fn manifest(State(app): State<App>) -> Result<Vec<u8>, StatusCode> {
    fs::read(app.cluster.root.join("manifest.json"))
        .await
        .map_err(|_| StatusCode::NOT_FOUND)
}
async fn blob(State(app): State<App>, Param(sha): Param<String>) -> Result<Response, StatusCode> {
    let missing = StatusCode::NOT_FOUND;
    if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(missing);
    }
    let root = &app.cluster.root;
    let path = app
        .catalog
        .lock()
        .await
        .resolve(root, &sha)
        .await
        .map_err(|_| missing)?;
    let path = fs::canonicalize(path).await.map_err(|_| missing)?;
    if !path.starts_with(fs::canonicalize(root).await.map_err(|_| missing)?) {
        return Err(missing);
    }
    let file = fs::File::open(path).await.map_err(|_| missing)?;
    let size = file.metadata().await.map_err(|_| missing)?.len();
    Ok((
        [(header::CONTENT_LENGTH, size.to_string())],
        Body::from_stream(ReaderStream::new(file)),
    )
        .into_response())
}
async fn upgrade(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
) -> Result<Response, StatusCode> {
    let get = |name: &str| {
        req.headers()
            .get(name)
            .and_then(|h| h.to_str().ok())
            .unwrap_or("")
    };
    let key = get("sec-websocket-key");
    if !get("upgrade").eq_ignore_ascii_case("websocket")
        || !get("connection")
            .split(',')
            .any(|s| s.trim().eq_ignore_ascii_case("upgrade"))
        || get("sec-websocket-version") != "13"
        || STANDARD.decode(key).map_or(true, |v| v.len() != 16)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let accept = websocket_accept(key);
    let kind = *req.extensions().get::<WorkerKind>().unwrap();
    let upgraded = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        if let Ok(io) = upgraded.await {
            let ws = WebSocket::new(TokioIo::new(io), WsRole::Server);
            let _ = pump(app.cluster, ws, peer, kind).await;
        }
    });
    Ok((
        StatusCode::SWITCHING_PROTOCOLS,
        [
            (header::UPGRADE, "websocket"),
            (header::CONNECTION, "Upgrade"),
            (header::SEC_WEBSOCKET_ACCEPT, &accept),
        ],
    )
        .into_response())
}
struct Registration(Arc<WorkerCluster>, u64);
impl Drop for Registration {
    fn drop(&mut self) {
        self.0.nodes.lock().unwrap().remove(&self.1);
        self.0.changed();
    }
}
async fn pump<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    cluster: Arc<WorkerCluster>,
    mut ws: WebSocket<T>,
    peer: SocketAddr,
    kind: WorkerKind,
) -> Result<(), ProtoError> {
    let limit = Duration::from_secs(cluster.server.heartbeat_timeout_secs.min(u32::MAX.into()));
    let WsMessage::Binary(data) = timeout(limit, ws.recv())
        .await
        .map_err(|_| ProtoError::Invalid("hello timeout"))??
    else {
        return Err(ProtoError::Invalid("hello"));
    };
    let WorkerToMaster::Hello(hello) = WorkerToMaster::decode(&data)? else {
        return Err(ProtoError::Invalid("hello"));
    };
    if hello.protocol_version != PROTOCOL_VERSION
        || hello.build_id != QSUITE_BUILD_ID
        || hello.kind != kind
        || hello.compute_threads == 0
        || hello.name.trim().is_empty()
    {
        return Err(ProtoError::Invalid("worker hello"));
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let id = cluster.next_id();
    let mut node = Node {
        hello,
        peer,
        connected_at: Utc::now(),
        state: WorkerState::Active,
        telemetry: Default::default(),
        pending: Default::default(),
        tx: tx.clone(),
    };
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        if kind == WorkerKind::Local && cluster.local_limit() == 0 {
            node.drain(cluster.grace)
        }
        nodes.insert(id, node);
    }
    let _registration = Registration(cluster.clone(), id);
    cluster.changed();
    let (mut read, mut write) = ws.split();
    let mut ticks = tokio::time::interval(Duration::from_secs(
        cluster.server.heartbeat_interval_secs.min(u32::MAX.into()),
    ));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let writer = async {
        loop {
            let frame = tokio::select! {
                Some(frame)=rx.recv()=>frame,
                _=ticks.tick()=>WsMessage::Ping(Vec::new())
            };
            timeout(limit, write.send(frame))
                .await
                .map_err(|_| ProtoError::Invalid("write timeout"))??;
        }
    };
    let reader = async {
        loop {
            match timeout(limit, read.recv())
                .await
                .map_err(|_| ProtoError::Invalid("heartbeat timeout"))??
            {
                WsMessage::Ping(data) => {
                    let _ = tx.send(WsMessage::Pong(data));
                }
                WsMessage::Close(_) => return Ok(()),
                WsMessage::Binary(data) => {
                    let msg = WorkerToMaster::decode(&data)?;
                    let mut nodes = cluster.nodes.lock().unwrap();
                    let Some(node) = nodes.get_mut(&id) else {
                        return Ok(());
                    };
                    match msg {
                        WorkerToMaster::Draining => {
                            node.state = WorkerState::Draining;
                            cluster.changed();
                        }
                        WorkerToMaster::Telemetry(t) => node.telemetry = t,
                        WorkerToMaster::Response {
                            req_id,
                            result,
                            telemetry,
                        } => {
                            node.telemetry = telemetry;
                            if let Some(pending) = node.pending.remove(&req_id) {
                                let _ = pending.reply.send(result);
                                if !node.remote() || (!node.active() && node.pending.is_empty()) {
                                    cluster.updates.send_replace(());
                                }
                            }
                        }
                        WorkerToMaster::Progress {
                            req_id,
                            done,
                            total,
                            line,
                        } => {
                            if let Some(tx) = node
                                .pending
                                .get(&req_id)
                                .and_then(|p| p.progress_tx.as_ref())
                            {
                                let _ = tx.send(KernelProgress { done, total, line });
                            }
                        }
                        WorkerToMaster::Log { .. } => {}
                        WorkerToMaster::Hello(_) => {
                            return Err(ProtoError::Invalid("duplicate hello"));
                        }
                    }
                }
                _ => {}
            }
        }
    };
    let mut closing = cluster.closing.subscribe();
    tokio::select! {
        result = reader => result,
        result = writer => result,
        _ = closing.wait_for(|s| *s) => Ok(())
    }
}
