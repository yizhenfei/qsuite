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
use qsuite_store::{CryptoDataStore, CryptoManifest, DataStore, Manifest, manifest_id_of_bytes};
use qsuite_worker_proto::ws::{WebSocket, WsMessage, WsRole, websocket_accept};
use std::{
    io,
    path::{Component, Path},
    time::SystemTime,
};
use tokio::{fs, net::TcpListener, time::timeout};
use tokio_util::io::ReaderStream;

#[cfg(test)]
mod handoff_tests;

enum WireTiming {
    Writer {
        taken: std::time::Instant,
        locked: std::time::Instant,
        checked: std::time::Instant,
    },
    Reply {
        send: std::time::Instant,
        sent: std::time::Instant,
    },
}

struct Dequeued {
    tag: FrameTag,
    frame: WsMessage,
    taken: Option<std::time::Instant>,
}

// Keep the dequeued frame and its actual receive time across select! turns.
// Controls, cancellation and heartbeats remain live even when a producer is
// descheduled inside send(). Never hold a lock while receiving a receipt.
async fn next_request(
    rx: &mut mpsc::UnboundedReceiver<Outbound>,
    queued: &mut Option<Dequeued>,
) -> Option<(Dequeued, bool)> {
    if queued.is_none() {
        let (tag, frame) = rx.recv().await?;
        let taken = tag.sampled.then(std::time::Instant::now);
        *queued = Some(Dequeued { tag, frame, taken });
    }
    let admitted = match &mut queued.as_mut()?.tag.receipt {
        Some(receipt) => receipt.await.is_ok(),
        None => true,
    };
    Some((queued.take()?, admitted))
}
impl WireTiming {
    fn fields(self) -> serde_json::Value {
        use observe::offset;
        match self {
            Self::Writer {
                taken,
                locked,
                checked,
            } => {
                serde_json::json!({"dequeued_us":offset(taken),"locked_us":offset(locked),"checked_us":offset(checked)})
            }
            Self::Reply { send, sent } => {
                serde_json::json!({"send_us":offset(send),"sent_us":offset(sent)})
            }
        }
    }
}
#[derive(Default)]
struct Catalog {
    current_version: Option<(SystemTime, u64)>,
    indexed_manifests: std::collections::HashSet<String>,
    paths: HashMap<String, PathBuf>,
}
impl Catalog {
    fn index_manifest(&mut self, manifest_id: String, manifest: &Manifest) {
        if !self.indexed_manifests.insert(manifest_id) {
            return;
        }
        for (rel, _, sha) in manifest.referenced_files() {
            let path = Path::new(rel);
            if path.components().all(|c| matches!(c, Component::Normal(_)))
                && path.extension().is_some_and(|e| e == "parquet")
            {
                self.paths.insert(sha.to_ascii_lowercase(), path.into());
            }
        }
    }
    async fn read_and_index(&mut self, file: &Path) -> io::Result<()> {
        let bytes = fs::read(file).await?;
        let id = manifest_id_of_bytes(&bytes);
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        manifest.validate_header().map_err(io::Error::other)?;
        self.index_manifest(id, &manifest);
        Ok(())
    }
    async fn reload(&mut self, root: &Path, version: (SystemTime, u64)) -> io::Result<()> {
        let current = root.join("manifest.json");
        self.paths.clear();
        self.indexed_manifests.clear();
        self.read_and_index(&current).await?;
        if let Ok(mut history) = fs::read_dir(root.join("manifest.history")).await {
            while let Some(entry) = history.next_entry().await? {
                if entry.path().extension().is_some_and(|e| e == "json")
                    && entry.file_type().await?.is_file()
                {
                    let _ = self.read_and_index(&entry.path()).await;
                }
            }
        }
        self.current_version = Some(version);
        Ok(())
    }
    async fn index_current_if_changed(&mut self, root: &Path) -> io::Result<(SystemTime, u64)> {
        let current = root.join("manifest.json");
        let meta = fs::metadata(&current).await?;
        let version = (meta.modified()?, meta.len());
        if self.current_version != Some(version) {
            let _ = self.read_and_index(&current).await;
            self.current_version = Some(version);
        }
        Ok(version)
    }
    async fn resolve(&mut self, root: &Path, sha: &str) -> io::Result<PathBuf> {
        let version = self.index_current_if_changed(root).await?;
        let key = sha.to_ascii_lowercase();
        if let Some(p) = self.paths.get(&key) {
            let full = root.join(p);
            if fs::metadata(&full).await.is_ok() {
                return Ok(full);
            }
        }
        self.reload(root, version).await?;
        self.paths
            .get(&key)
            .map(|p| root.join(p))
            .ok_or(io::ErrorKind::NotFound.into())
    }
}
#[derive(Default)]
struct CryptoCatalog {
    current_version: Option<(SystemTime, u64)>,
    indexed_manifests: std::collections::HashSet<String>,
    paths: HashMap<String, PathBuf>,
}
impl CryptoCatalog {
    fn index_manifest(&mut self, manifest_id: String, manifest: &CryptoManifest) {
        if !self.indexed_manifests.insert(manifest_id) {
            return;
        }
        for (rel, _, sha) in manifest.referenced_files() {
            let path = Path::new(rel);
            if path.components().all(|c| matches!(c, Component::Normal(_)))
                && path.extension().is_some_and(|e| e == "parquet")
            {
                self.paths.insert(sha.to_ascii_lowercase(), path.into());
            }
        }
    }
    async fn read_and_index(&mut self, file: &Path) -> io::Result<()> {
        let bytes = fs::read(file).await?;
        let id = manifest_id_of_bytes(&bytes);
        let manifest: CryptoManifest = serde_json::from_slice(&bytes)?;
        manifest.validate_header().map_err(io::Error::other)?;
        self.index_manifest(id, &manifest);
        Ok(())
    }
    async fn reload(&mut self, root: &Path, version: (SystemTime, u64)) -> io::Result<()> {
        let current = root.join("manifest.json");
        self.paths.clear();
        self.indexed_manifests.clear();
        self.read_and_index(&current).await?;
        if let Ok(mut history) = fs::read_dir(root.join("manifest.history")).await {
            while let Some(entry) = history.next_entry().await? {
                if entry.path().extension().is_some_and(|e| e == "json")
                    && entry.file_type().await?.is_file()
                {
                    let _ = self.read_and_index(&entry.path()).await;
                }
            }
        }
        self.current_version = Some(version);
        Ok(())
    }
    async fn index_current_if_changed(&mut self, root: &Path) -> io::Result<(SystemTime, u64)> {
        let current = root.join("manifest.json");
        let meta = fs::metadata(&current).await?;
        let version = (meta.modified()?, meta.len());
        if self.current_version != Some(version) {
            let _ = self.read_and_index(&current).await;
            self.current_version = Some(version);
        }
        Ok(version)
    }
    async fn resolve(&mut self, root: &Path, sha: &str) -> io::Result<PathBuf> {
        let version = self.index_current_if_changed(root).await?;
        let key = sha.to_ascii_lowercase();
        if let Some(p) = self.paths.get(&key) {
            let full = root.join(p);
            if fs::metadata(&full).await.is_ok() {
                return Ok(full);
            }
        }
        self.reload(root, version).await?;
        self.paths
            .get(&key)
            .map(|p| root.join(p))
            .ok_or(io::ErrorKind::NotFound.into())
    }
}
#[derive(Clone)]
struct App {
    cluster: Arc<WorkerCluster>,
    catalog: Arc<tokio::sync::Mutex<Catalog>>,
    crypto_catalog: Arc<tokio::sync::Mutex<CryptoCatalog>>,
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
            crypto_catalog: Default::default(),
        };
        let router = Router::new()
            .route("/internal/v1/ws", get(upgrade))
            .route("/internal/v1/cas/manifest", get(manifest))
            .route(
                "/internal/v1/cas/manifests/{manifest_id}",
                get(manifest_by_id),
            )
            .route("/internal/v1/cas/blobs/{sha}", get(blob))
            .route("/internal/v1/cas/crypto/manifest", get(crypto_manifest))
            .route(
                "/internal/v1/cas/crypto/manifests/{manifest_id}",
                get(crypto_manifest_by_id),
            )
            .route("/internal/v1/cas/crypto/blobs/{sha}", get(crypto_blob))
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
async fn manifest_by_id(
    State(app): State<App>,
    Param(manifest_id): Param<String>,
) -> Result<Vec<u8>, StatusCode> {
    let root_buf = app.cluster.root.clone();
    let id = manifest_id.clone();
    let bytes =
        tokio::task::spawn_blocking(move || DataStore::new(root_buf).resolve_manifest_bytes(&id))
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .map_err(|_| StatusCode::NOT_FOUND)?;
    if let Ok(parsed) = serde_json::from_slice::<Manifest>(&bytes) {
        let resolved_id = manifest_id_of_bytes(&bytes);
        app.catalog
            .lock()
            .await
            .index_manifest(resolved_id, &parsed);
    }
    Ok(bytes)
}
async fn crypto_manifest_by_id(
    State(app): State<App>,
    Param(manifest_id): Param<String>,
) -> Result<Vec<u8>, StatusCode> {
    let root_buf = app.cluster.root.join("crypto");
    let id = manifest_id.clone();
    let bytes = tokio::task::spawn_blocking(move || {
        CryptoDataStore::new(root_buf).resolve_manifest_bytes(&id)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::NOT_FOUND)?;
    if let Ok(parsed) = serde_json::from_slice::<CryptoManifest>(&bytes) {
        let resolved_id = manifest_id_of_bytes(&bytes);
        app.crypto_catalog
            .lock()
            .await
            .index_manifest(resolved_id, &parsed);
    }
    Ok(bytes)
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
async fn crypto_manifest(State(app): State<App>) -> Result<Vec<u8>, StatusCode> {
    fs::read(app.cluster.root.join("crypto").join("manifest.json"))
        .await
        .map_err(|_| StatusCode::NOT_FOUND)
}
async fn crypto_blob(
    State(app): State<App>,
    Param(sha): Param<String>,
) -> Result<Response, StatusCode> {
    let missing = StatusCode::NOT_FOUND;
    if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(missing);
    }
    let root = app.cluster.root.join("crypto");
    let path = app
        .crypto_catalog
        .lock()
        .await
        .resolve(&root, &sha)
        .await
        .map_err(|_| missing)?;
    let path = fs::canonicalize(path).await.map_err(|_| missing)?;
    if !path.starts_with(fs::canonicalize(&root).await.map_err(|_| missing)?) {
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
            if let Err(error) = pump(app.cluster, ws, peer, kind).await {
                eprintln!("qworker {peer}: {error}");
            }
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
        self.0.clear_screen_revisions(self.1);
        self.0.scheduler.lock().unwrap().forget_worker(self.1);
        let session_id = {
            let mut nodes = self.0.nodes.lock().unwrap();
            nodes.remove(&self.1).map(|n| {
                if n.state == WorkerState::Active
                    && (n.hello.kind == WorkerKind::Remote || !n.pending.is_empty())
                {
                    self.0
                        .observations
                        .lock()
                        .unwrap()
                        .offline
                        .insert(self.1, n.hello.name);
                }
                n.hello.session_id
            })
        };
        if let Some(session_id) = session_id {
            self.0.release_worker_session(self.1, &session_id);
        }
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
    let hello = match WorkerToMaster::decode(&data) {
        Ok(WorkerToMaster::Hello(h)) => {
            validate_hello(h, kind, &cluster.server.authorized_build_workers)
        }
        _ => Err("invalid worker hello or unsupported protocol version"),
    };
    let hello = match hello {
        Ok(h) => h,
        Err(reason) => {
            ws.send(WsMessage::Close(Some((1008, reason.into()))))
                .await?;
            return Err(ProtoError::Invalid(reason));
        }
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (control, mut controls) = mpsc::unbounded_channel();
    let node = Node {
        state_version: 1,
        control: control.clone(),
        manual: false,
        drain_requested: false,
        drain_flushed_at: None,
        drain_acknowledged: false,
        refilling: true,
        hello,
        peer,
        connected_at: Utc::now(),
        state: WorkerState::Active,
        telemetry: Default::default(),
        pending: Default::default(),
        tx,
    };
    let session = observe::enabled().then(|| observe::Key::new(&node.hello.session_id, 0).session);
    let (id, persisted) = cluster.register_node(node);
    if let Some(s) = &session {
        observe::event(
            "registered",
            || serde_json::json!({"session":s,"worker_id":id}),
        );
    }
    let wire = |req_id: u64,
                status: &'static str,
                started: Option<u64>,
                decoded: Option<u64>,
                handoff: Option<WireTiming>| {
        if let Some(s) = &session {
            observe::event(
                "wire",
                || serde_json::json!({"worker_id":id,"key":{"req_id":req_id,"session":s},"status":status,"start_us":started,"decoded_us":decoded,"handoff":handoff.map(WireTiming::fields)}),
            );
        }
    };
    let _registration = Registration(cluster.clone(), id);
    if let Some((version, raw)) = persisted {
        let target = cluster.clone();
        let _ = tokio::task::spawn_blocking(move || target.persist_registry(version, &raw)).await;
    }
    cluster.changed();
    let (mut read, mut write) = ws.split();
    let mut ticks = tokio::time::interval(Duration::from_secs(
        cluster.server.heartbeat_interval_secs.min(u32::MAX.into()),
    ));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let writer = async {
        let mut queued = None;
        loop {
            let mut request = None;
            let mut handoff = None;
            let (tag, frame) = tokio::select! {
                biased;
                Some((tag, frame)) = controls.recv() => (tag.id, frame),
                Some((Dequeued { tag, frame, taken }, admitted)) = next_request(&mut rx, &mut queued) => {
                    let FrameTag { id: req, sampled, .. } = tag;
                    let locked;
                    let closed_session = {
                        let mut nodes = cluster.nodes.lock().unwrap();
                        locked = taken.map(|_| std::time::Instant::now());
                        let Some(n) = nodes.get_mut(&id) else { return Ok(()) };
                        let mut pending = n.pending.get_mut(&req);
                        if let Some(p) = pending.as_deref() && session.is_some() && p.workload.observable() {
                            request = Some(req);
                        }
                        if let Some(p) = pending.as_deref_mut() {
                            p.sampled = sampled;
                        }
                        if !admitted || pending.is_none_or(|p| p.cancelled()) {
                            let sid = n.hello.session_id.clone();
                            n.complete(req, cluster.grace);
                            Some(sid)
                        } else {
                            None
                        }
                    };
                    if let (Some(taken),Some(locked))=(taken,locked) {
                        handoff=Some(WireTiming::Writer {taken,locked,checked:std::time::Instant::now()});
                    }
                    if let Some(sid) = closed_session {
                        wire(req,"unsent_closed",None,None,handoff);
                        cluster.release_lease_by_req(id, &sid, req);
                        cluster.updates.send_replace(());
                        continue;
                    }
                    (0, frame)
                },
                _ = ticks.tick() => (0, WsMessage::Ping(Vec::new()))
            };
            let started = request.and_then(|_| observe::now());
            let result = timeout(limit, write.send(frame)).await;
            if let Some(req) = request {
                wire(
                    req,
                    match &result {
                        Ok(Ok(_)) => "written",
                        Ok(Err(_)) => "write_failed",
                        Err(_) => "write_timeout",
                    },
                    started,
                    None,
                    handoff,
                );
            }
            result.map_err(|_| ProtoError::Invalid("write timeout"))??;
            if tag == CONTROL_DRAIN_TAG {
                let mut schedule_grace = false;
                if let Some(n) = cluster.nodes.lock().unwrap().get_mut(&id)
                    && n.drain_flushed_at.is_none()
                {
                    n.drain_flushed_at = Some(std::time::Instant::now());
                    schedule_grace = true;
                }
                cluster.changed();
                if schedule_grace {
                    let target = cluster.clone();
                    let grace = Duration::from_secs(cluster.grace.min(u32::MAX.into()));
                    tokio::spawn(async move {
                        tokio::time::sleep(grace).await;
                        target.scale_wake.notify_one();
                    });
                }
            }
        }
    };
    let reader = async {
        loop {
            match timeout(limit, read.recv())
                .await
                .map_err(|_| ProtoError::Invalid("heartbeat timeout"))??
            {
                WsMessage::Ping(data) => {
                    let _ = control.send((FrameTag::control(0), WsMessage::Pong(data)));
                }
                WsMessage::Close(_) => return Ok(()),
                WsMessage::Binary(data) => {
                    let received = observe::now();
                    let msg = match WorkerToMaster::decode(&data) {
                        Ok(msg) => msg,
                        Err(error) => {
                            fail_malformed_frame(&cluster, id, peer, &data, error);
                            continue;
                        }
                    };
                    let decoded = observe::now();
                    let mut nodes = cluster.nodes.lock().unwrap();
                    let Some(node) = nodes.get_mut(&id) else {
                        return Ok(());
                    };
                    match msg {
                        WorkerToMaster::Draining => {
                            if node.active() || node.manual {
                                node.state_version += 1;
                            }
                            node.manual = false;
                            node.state = WorkerState::Draining;
                            node.drain_requested = true;
                            node.drain_acknowledged = true;
                            drop(nodes);
                            cluster.clear_screen_revisions(id);
                            cluster.changed();
                        }
                        WorkerToMaster::Telemetry(t) => {
                            accept_report(&node.hello, &mut node.telemetry, t);
                            cluster.updates.send_replace(());
                        }
                        WorkerToMaster::Response {
                            req_id,
                            result,
                            telemetry,
                            stats,
                        } => {
                            if !telemetry.session_id.is_empty()
                                && telemetry.session_id != node.hello.session_id
                            {
                                drop(nodes);
                                wire(req_id, "wrong_session", received, decoded, None);
                                continue;
                            }
                            accept_report(&node.hello, &mut node.telemetry, telemetry);
                            let sid = node.hello.session_id.clone();
                            let completed = node.complete(req_id, cluster.grace);
                            if completed.is_some() {
                                #[allow(clippy::float_arithmetic)]
                                {
                                    let mut observations = cluster.observations.lock().unwrap();
                                    let sums =
                                        observations.completed.entry(sid.clone()).or_default();
                                    sums.0 = sums.0.saturating_add(stats.memory_wait_ms);
                                    if result.is_ok() {
                                        sums.1 += stats.compute_core_secs.max(0.0);
                                    }
                                }
                            }
                            drop(nodes);
                            cluster.release_lease_by_req(id, &sid, req_id);
                            if let Some(pending) = completed {
                                let send = pending.sampled.then(std::time::Instant::now);
                                let delivered = pending.reply.send((result, stats)).is_ok();
                                let handoff = send.map(|send| WireTiming::Reply {
                                    send,
                                    sent: std::time::Instant::now(),
                                });
                                cluster.updates.send_replace(());
                                if pending.workload.observable() || !delivered {
                                    wire(
                                        req_id,
                                        if delivered { "delivered" } else { "late" },
                                        received,
                                        decoded,
                                        handoff,
                                    );
                                }
                            } else {
                                wire(req_id, "unmatched", received, decoded, None);
                            }
                        }
                        WorkerToMaster::Progress {
                            req_id,
                            stage,
                            done,
                            total,
                            line,
                            fraction,
                        } => {
                            let mut progress_advanced = false;
                            if let Some(frac) = fraction.filter(|f| f.is_finite())
                                && !node.telemetry.memory_waiters.contains(&req_id)
                            {
                                let clamped = frac.clamp(0.0, 1.0);
                                node.telemetry
                                    .request_progress
                                    .entry(req_id)
                                    .and_modify(|p| {
                                        if clamped > *p {
                                            *p = clamped;
                                            progress_advanced = true;
                                        }
                                    })
                                    .or_insert_with(|| {
                                        progress_advanced = true;
                                        clamped
                                    });
                            }
                            if let Some(tx) = node
                                .pending
                                .get(&req_id)
                                .and_then(|p| p.progress_tx.as_ref())
                            {
                                let _ = tx.send(KernelProgress {
                                    stage,
                                    done,
                                    total,
                                    line,
                                    fraction,
                                });
                            }
                            if progress_advanced {
                                cluster.updates.send_replace(());
                            }
                        }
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

fn fail_malformed_frame(
    cluster: &WorkerCluster,
    id: u64,
    peer: SocketAddr,
    data: &[u8],
    error: ProtoError,
) {
    let Some(req_id) = peek_worker_response_req_id(data) else {
        eprintln!("qworker {peer}: dropping malformed frame: {error}");
        return;
    };
    let (sid, completed) = {
        let mut nodes = cluster.nodes.lock().unwrap();
        let Some(node) = nodes.get_mut(&id) else {
            return;
        };
        (
            node.hello.session_id.clone(),
            node.complete(req_id, cluster.grace),
        )
    };
    eprintln!("qworker {peer}: malformed response for req {req_id}: {error}");
    cluster.release_lease_by_req(id, &sid, req_id);
    if let Some(pending) = completed {
        let err = ComputeErrorWire {
            kind: ErrorKind::DeterministicInput,
            message: format!("malformed worker response for req {req_id}: {error}"),
            cancelled: false,
            retryable: false,
        };
        let _ = pending.reply.send((Err(err), ChunkExecStats::default()));
        cluster.updates.send_replace(());
    }
}

fn validate_hello(
    h: WorkerHello,
    kind: WorkerKind,
    authorized_build_workers: &[String],
) -> Result<WorkerHello, &'static str> {
    if h.protocol_version != PROTOCOL_VERSION {
        return Err("qworker protocol version mismatch");
    }
    if h.build_id != QSUITE_BUILD_ID {
        return Err("qworker build_id mismatch");
    }
    if h.kind != kind
        || h.name.trim().is_empty()
        || h.worker_id.trim().is_empty()
        || h.session_id.trim().is_empty()
    {
        return Err("invalid qworker identity or role");
    }
    if h.compute_threads == 0
        || h.cpu_cores == 0
        || h.combine_slots == 0
        || h.memory_limit_mb < 512
        || h.memory_limit_mb > h.total_memory_mb
        || h.field_cache_limit_mb
            .saturating_add(h.dedup_cache_limit_mb)
            > h.memory_limit_mb
    {
        return Err("invalid qworker resource budget");
    }
    if h.capabilities.compute_kinds.is_empty() {
        return Err("incompatible qworker capabilities");
    }
    if h.capabilities.target_abi.validate().is_err() {
        return Err("invalid qworker target ABI");
    }
    let has_compile_kind = h
        .capabilities
        .compute_kinds
        .contains(&ComputeKind::CompileStrategy);
    if h.capabilities.supports_strategy_compile != has_compile_kind
        || (h.capabilities.supports_strategy_compile
            && h.capabilities.strategy_sdk_fingerprint.is_none())
    {
        return Err("inconsistent strategy compile capability");
    }
    if h.capabilities.supports_strategy_compile {
        let authorized = kind == WorkerKind::Remote
            && authorized_build_workers
                .iter()
                .any(|id| id.trim() == h.worker_id.trim());
        let expected_sdk = qsuite_worker_proto::strategy_sdk_fingerprint();
        if !authorized
            || h.capabilities.strategy_sdk_fingerprint.as_deref() != Some(expected_sdk.as_str())
        {
            return Err("unauthorized strategy compile capability");
        }
    }
    Ok(h)
}
fn accept_report(h: &WorkerHello, current: &mut WorkerTelemetry, mut next: WorkerTelemetry) {
    if h.session_id == next.session_id && next.report_seq > current.report_seq {
        for (&req_id, &prev_frac) in &current.request_progress {
            if next.request_running_ms.contains_key(&req_id)
                || next.memory_waiters.contains(&req_id)
            {
                next.request_progress
                    .entry(req_id)
                    .and_modify(|p| *p = p.max(prev_frac))
                    .or_insert(prev_frac);
            }
        }
        *current = next;
    }
}
#[test]
fn handshake_and_session_reports() {
    let hello = WorkerHello {
        worker_id: "worker".into(),
        session_id: "a".into(),
        memory_limit_mb: 768,
        capabilities: WorkerCapabilities::new(false),
        name: "n".into(),
        kind: WorkerKind::Remote,
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 2,
        compute_threads: 2,
        total_memory_mb: 1024,
        field_cache_limit_mb: 128,
        dedup_cache_limit_mb: 128,
        cas_disk_limit_mb: 0,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
    };
    let validate = |h| validate_hello(h, WorkerKind::Remote, &[]);
    validate(hello.clone()).unwrap();
    assert!(
        validate(WorkerHello {
            protocol_version: PROTOCOL_VERSION - 1,
            ..hello.clone()
        })
        .unwrap_err()
        .contains("protocol")
    );
    assert!(
        validate(WorkerHello {
            build_id: format!("{QSUITE_BUILD_ID}-old"),
            ..hello.clone()
        })
        .unwrap_err()
        .contains("build")
    );
    validate(WorkerHello {
        capabilities: WorkerCapabilities::new(false),
        ..hello.clone()
    })
    .unwrap();
    assert_eq!(
        validate(WorkerHello {
            capabilities: WorkerCapabilities {
                compute_kinds: Vec::new(),
                ..WorkerCapabilities::new(false)
            },
            ..hello.clone()
        })
        .unwrap_err(),
        "incompatible qworker capabilities"
    );
    let authorized = vec!["builder-1".to_owned()];
    let compiler_hello = WorkerHello {
        worker_id: "builder-1".into(),
        capabilities: WorkerCapabilities::new(false).with_strategy_compile(true),
        ..hello.clone()
    };
    // Ordinary/unauthorized worker spoofing supports_strategy_compile is rejected.
    assert_eq!(
        validate_hello(compiler_hello.clone(), WorkerKind::Remote, &[]).unwrap_err(),
        "unauthorized strategy compile capability"
    );
    // Authorized remote worker with matching SDK fingerprint succeeds.
    validate_hello(compiler_hello.clone(), WorkerKind::Remote, &authorized).unwrap();
    // Local worker cannot claim strategy compile capability even if listed.
    assert_eq!(
        validate_hello(
            WorkerHello {
                kind: WorkerKind::Local,
                ..compiler_hello.clone()
            },
            WorkerKind::Local,
            &authorized
        )
        .unwrap_err(),
        "unauthorized strategy compile capability"
    );
    // Mismatched SDK fingerprint is rejected.
    assert_eq!(
        validate_hello(
            WorkerHello {
                capabilities: WorkerCapabilities {
                    strategy_sdk_fingerprint: Some("sdk-v0-deadbeef".into()),
                    ..compiler_hello.capabilities.clone()
                },
                ..compiler_hello.clone()
            },
            WorkerKind::Remote,
            &authorized
        )
        .unwrap_err(),
        "unauthorized strategy compile capability"
    );
    // Inconsistent supports_strategy_compile vs compute_kinds is rejected.
    assert_eq!(
        validate_hello(
            WorkerHello {
                capabilities: WorkerCapabilities {
                    supports_strategy_compile: true,
                    strategy_sdk_fingerprint: Some(qsuite_worker_proto::strategy_sdk_fingerprint()),
                    ..WorkerCapabilities::new(false)
                },
                ..compiler_hello
            },
            WorkerKind::Remote,
            &authorized
        )
        .unwrap_err(),
        "inconsistent strategy compile capability"
    );
    let mut current = WorkerTelemetry::default();
    for (id, seq, busy) in [("a", 2, 2), ("a", 1, 0), ("a", 2, 1), ("b", 3, 0)] {
        accept_report(
            &hello,
            &mut current,
            WorkerTelemetry {
                session_id: id.into(),
                report_seq: seq,
                busy_threads: busy,
                ..Default::default()
            },
        );
    }
    assert_eq!((current.report_seq, current.busy_threads), (2, 2));
}

#[tokio::test]
async fn historical_cas_manifest_endpoint_serves_archived_snapshot_and_pin_registry_tracks_refs() {
    use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
    use qsuite_store::DataStore;
    let dir = tempfile::tempdir().unwrap();
    let market_dir = dir.path().join("market");
    let store = DataStore::new(&market_dir);
    let publish_day = |date: &str| {
        let cal = TradingCalendar::new(vec![CALENDAR_START_DATE, date.parse().unwrap()]).unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        let bytes = std::fs::read(store.manifest_path()).unwrap();
        let id = qsuite_store::manifest_id_of_bytes(&bytes);
        (id, bytes)
    };
    let (id_v1, bytes_v1) = publish_day("1990-12-20");

    let mut cfg = crate::JobsConfig::new(qsuite_storage::StorageLayout::new(
        dir.path().to_path_buf(),
        qsuite_storage::PathSource::Derived,
    ));
    cfg.layout.market_dir = market_dir.clone();
    let pool = SqlitePool::open_with_init(
        cfg.layout.db_path(),
        &Default::default(),
        1,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    cfg.worker.local_enabled = false;
    let cluster = WorkerCluster::new(&cfg, pool, Arc::new(Notify::new())).unwrap();

    // Pin v1 before v2 is published.
    let pin_v1 = cluster.pin_current_manifest().unwrap().unwrap();
    assert_eq!(pin_v1.manifest_id(), id_v1);
    assert!(cluster.active_pinned_manifests().contains(&id_v1));

    // Publish v2, which archives v1 into manifest.history/.
    let (id_v2, bytes_v2) = publish_day("1990-12-21");
    assert_ne!(id_v1, id_v2);

    let app = App {
        cluster: cluster.clone(),
        catalog: Default::default(),
        crypto_catalog: Default::default(),
    };
    // Historical endpoint resolves archived v1 AND current v2 by exact SHA-256!
    assert_eq!(
        manifest_by_id(State(app.clone()), Param(id_v1.clone()))
            .await
            .unwrap(),
        bytes_v1
    );
    assert_eq!(
        manifest_by_id(State(app.clone()), Param(id_v2.clone()))
            .await
            .unwrap(),
        bytes_v2
    );
    assert_eq!(
        manifest_by_id(State(app), Param("f".repeat(64))).await,
        Err(StatusCode::NOT_FOUND)
    );

    // Dropping ManifestPin releases the reference cleanly.
    drop(pin_v1);
    assert!(!cluster.active_pinned_manifests().contains(&id_v1));
}

#[tokio::test]
async fn malformed_response_fails_only_target_request_and_keeps_worker_alive() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::JobsConfig::new(qsuite_storage::StorageLayout::new(
        dir.path().to_path_buf(),
        qsuite_storage::PathSource::Derived,
    ));
    cfg.worker.local_enabled = false;
    let pool = SqlitePool::open_with_init(
        cfg.layout.db_path(),
        &Default::default(),
        1,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    let cluster = WorkerCluster::new(&cfg, pool, Arc::new(Notify::new())).unwrap();
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let server_ws = WebSocket::new(server_io, WsRole::Server);
    let mut client_ws = WebSocket::new(client_io, WsRole::Client);
    let peer: SocketAddr = "127.0.0.1:41234".parse().unwrap();
    let server_task = tokio::spawn({
        let cluster = cluster.clone();
        async move { pump(cluster, server_ws, peer, WorkerKind::Remote).await }
    });

    let hello = WorkerHello {
        worker_id: "w-malformed".into(),
        session_id: "sess-1".into(),
        memory_limit_mb: 768,
        capabilities: WorkerCapabilities::new(false),
        name: "w-malformed".into(),
        kind: WorkerKind::Remote,
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 2,
        compute_threads: 2,
        total_memory_mb: 1024,
        field_cache_limit_mb: 128,
        dedup_cache_limit_mb: 128,
        cas_disk_limit_mb: 0,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
    };
    client_ws
        .send(WsMessage::Binary(
            WorkerToMaster::Hello(hello).encode().unwrap(),
        ))
        .await
        .unwrap();

    let (id, rx1, rx2) = loop {
        let maybe_id = {
            let mut nodes = cluster.nodes.lock().unwrap();
            if let Some((&id, node)) = nodes.iter_mut().next() {
                let (tx1, rx1) = oneshot::channel();
                let (tx2, rx2) = oneshot::channel();
                node.pending.insert(
                    1,
                    Pending {
                        cancel_requested: false,
                        sampled: false,
                        load: None,
                        progress_tx: None,
                        workload: WorkloadId::GpRun(1),
                        reply: tx1,
                    },
                );
                node.pending.insert(
                    2,
                    Pending {
                        cancel_requested: false,
                        sampled: false,
                        load: None,
                        progress_tx: None,
                        workload: WorkloadId::BacktestTask(2),
                        reply: tx2,
                    },
                );
                Some((id, rx1, rx2))
            } else {
                None
            }
        };
        if let Some(found) = maybe_id {
            break found;
        }
        tokio::task::yield_now().await;
    };

    // 1. Corrupt non-JSON frame is dropped without closing the worker socket.
    client_ws
        .send(WsMessage::Binary(b"not-a-qsw1-frame".to_vec()))
        .await
        .unwrap();

    // 2. Malformed Response (JSON null in plain f64 field) fails only req_id = 1.
    let bad_resp = encode_frame(
        &serde_json::json!({
            "Response": {
                "req_id": 1,
                "result": {
                    "Ok": {
                        "GpBatchEvaluated": {
                            "meta": {
                                "warmup_days": 0,
                                "fp_config_hash": "h",
                                "panel_scope": "s",
                                "expected_dims": [1, 1]
                            },
                            "items": [{
                                "key_id": 0,
                                "metrics": {
                                    "Ok": {
                                        "coverage_ratio": null,
                                        "max_tie_ratio": 0.0,
                                        "ic_periods": 0,
                                        "rank_ic_mean": null,
                                        "rank_ic_std": null,
                                        "rank_ic_ann_ir": null,
                                        "pos_subperiod_ratio": 0.0,
                                        "rank_autocorr_1d": null,
                                        "viable": false
                                    }
                                },
                                "fingerprint": null
                            }],
                            "perf": {},
                            "batch": {}
                        }
                    }
                },
                "telemetry": serde_json::to_value(WorkerTelemetry::default()).unwrap(),
                "stats": serde_json::to_value(ChunkExecStats::default()).unwrap()
            }
        }),
        &[],
    )
    .unwrap();
    client_ws.send(WsMessage::Binary(bad_resp)).await.unwrap();

    let (res1, _) = timeout(Duration::from_secs(5), rx1).await.unwrap().unwrap();
    let err1 = res1.unwrap_err();
    assert_eq!(err1.kind, ErrorKind::DeterministicInput);
    assert!(!err1.retryable);
    assert!(err1.message.contains("malformed worker response for req 1"));

    // Worker stays registered and healthy co-located req_id = 2 succeeds.
    assert!(cluster.nodes.lock().unwrap().contains_key(&id));
    let good_resp = WorkerToMaster::Response {
        req_id: 2,
        result: Ok(ComputeResponse::RoundFinalized),
        telemetry: WorkerTelemetry {
            session_id: "sess-1".into(),
            report_seq: 1,
            ..Default::default()
        },
        stats: ChunkExecStats::default(),
    }
    .encode()
    .unwrap();
    client_ws.send(WsMessage::Binary(good_resp)).await.unwrap();

    let (res2, _) = timeout(Duration::from_secs(5), rx2).await.unwrap().unwrap();
    assert!(matches!(res2, Ok(ComputeResponse::RoundFinalized)));

    client_ws.send(WsMessage::Close(None)).await.unwrap();
    server_task.await.unwrap().unwrap();
}
