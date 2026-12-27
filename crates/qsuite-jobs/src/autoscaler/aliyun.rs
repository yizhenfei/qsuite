use super::CloudBillingKind;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use qsuite_storage::config::AliyunAutoscalerConfig;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fmt::Write,
    net::IpAddr,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use ureq::http::{Request, Uri};

const ESCAPES: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
const EMPTY_HASH: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const ALGORITHM: &str = "ACS3-HMAC-SHA256";
type Result<T> = std::result::Result<T, AliyunError>;

#[derive(Debug, thiserror::Error)]
pub(super) enum AliyunError {
    #[error("阿里云 ECS {action} 失败（{code}）")]
    Api {
        action: &'static str,
        code: String,
        kind: ErrorKind,
    },
    #[error("未找到适用于该规格的 Debian x86_64 系统镜像")]
    NoImage,
    #[error("云操作持久化失败")]
    Persistence,
    #[error("{0}")]
    Invalid(&'static str),
    #[error("拒绝释放实例（{0}）")]
    SafetyGuardrail(&'static str),
}

#[derive(Debug)]
pub(super) enum ErrorKind {
    Fatal,
    Disk,
    NotFound,
    Other,
}

impl AliyunError {
    fn retry_candidate(&self) -> bool {
        matches!(
            self,
            Self::Api {
                kind: ErrorKind::Other | ErrorKind::Disk | ErrorKind::NotFound,
                ..
            } | Self::NoImage
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct CloudInstance {
    pub instance_id: String,
    pub instance_name: String,
    pub host_name: String,
    pub instance_type: String,
    pub zone_id: String,
    pub vswitch_id: String,
    pub private_ip: Option<String>,
    pub status: String,
    pub cpu: usize,
    pub memory: u64,
    pub instance_charge_type: String,
    pub spot_strategy: String,
    pub created_at: Option<DateTime<Utc>>,
    pub tags: HashMap<String, String>,
}

pub(super) struct LaunchedInstance {
    pub instance_id: String,
    pub host_name: String,
    pub instance_type: String,
    pub vswitch_id: String,
    pub billing: CloudBillingKind,
}

fn timestamp(value: &Value) -> Option<DateTime<Utc>> {
    let s = value.as_str()?;
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.to_utc())
        .ok()
        .or_else(|| {
            NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%MZ")
                .ok()
                .map(|t| t.and_utc())
        })
}

impl CloudInstance {
    fn parse(v: &Value) -> Result<Self> {
        let field = |k: &str| v[k].as_str().unwrap_or_default().to_owned();
        let vpc = &v["VpcAttributes"];
        let tags = v["Tags"]["Tag"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tag| {
                Some((
                    tag["TagKey"].as_str()?.to_owned(),
                    tag["TagValue"].as_str()?.to_owned(),
                ))
            })
            .collect();
        Ok(Self {
            instance_id: v["InstanceId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or(AliyunError::Invalid("ECS 缺少实例 ID"))?
                .into(),
            instance_name: field("InstanceName"),
            host_name: field("HostName"),
            instance_type: field("InstanceType"),
            zone_id: field("ZoneId"),
            vswitch_id: vpc["VSwitchId"].as_str().unwrap_or_default().into(),
            private_ip: vpc["PrivateIpAddress"]["IpAddress"][0]
                .as_str()
                .map(String::from),
            status: field("Status"),
            cpu: v["Cpu"].as_u64().unwrap_or_default() as usize,
            memory: v["Memory"].as_u64().unwrap_or_default(),
            instance_charge_type: field("InstanceChargeType"),
            spot_strategy: field("SpotStrategy"),
            created_at: timestamp(&v["CreationTime"]),
            tags,
        })
    }
    pub fn billing(&self) -> CloudBillingKind {
        match self.spot_strategy.as_str() {
            "SpotAsPriceGo" | "SpotWithPriceLimit" => CloudBillingKind::Spot,
            "" if self.tags.get("qsuite:billing").is_some_and(|v| v == "spot") => {
                CloudBillingKind::Spot
            }
            _ => CloudBillingKind::PayAsYouGo,
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(out, "{b:02x}").unwrap();
    }
    out
}

pub(super) fn random_hex<const N: usize>() -> Result<String> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| AliyunError::Invalid("无法生成随机数"))?;
    Ok(hex(&bytes))
}

fn canonical_query(params: &[(&str, &str)]) -> String {
    let encode = |s: &str| utf8_percent_encode(s, ESCAPES).to_string();
    let mut parts: Vec<_> = params.iter().map(|(k, v)| (encode(k), encode(v))).collect();
    parts.sort_unstable();
    parts
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn headers<'a>(
    host: &'a str,
    action: &'a str,
    date: &'a str,
    nonce: &'a str,
) -> [(&'static str, &'a str); 6] {
    [
        ("host", host),
        ("x-acs-action", action),
        ("x-acs-content-sha256", EMPTY_HASH),
        ("x-acs-date", date),
        ("x-acs-signature-nonce", nonce),
        ("x-acs-version", "2014-05-26"),
    ]
}

fn canonical_request(method: &str, query: &str, headers: &[(&str, &str)]) -> (String, String) {
    let names = headers
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join(";");
    let lines: String = headers
        .iter()
        .map(|(k, v)| format!("{k}:{}\n", v.trim()))
        .collect();
    (
        format!("{method}\n/\n{query}\n{lines}\n{names}\n{EMPTY_HASH}"),
        names,
    )
}

fn authorization(cfg: &AliyunAutoscalerConfig, request: &str, names: &str) -> String {
    let to_sign = format!("{ALGORITHM}\n{}", hex(&Sha256::digest(request)));
    let mut mac = Hmac::<Sha256>::new_from_slice(cfg.access_key_secret.as_bytes()).unwrap();
    mac.update(to_sign.as_bytes());
    let signature = hex(&mac.finalize().into_bytes());
    format!(
        "{ALGORITHM} Credential={},SignedHeaders={names},Signature={signature}",
        cfg.access_key_id
    )
}

pub(super) struct AliyunEcsClient {
    cfg: AliyunAutoscalerConfig,
    agent: ureq::Agent,
    images: Mutex<HashMap<String, String>>,
    worker_token: String,
    interrupted: AtomicBool,
}

impl AliyunEcsClient {
    pub fn new(cfg: AliyunAutoscalerConfig, worker_token: String) -> Self {
        let agent = ureq::Agent::config_builder()
            .max_redirects(0)
            .proxy(None)
            .timeout_global(Some(Duration::from_secs(15)))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            cfg,
            agent,
            images: Mutex::default(),
            worker_token,
            interrupted: AtomicBool::new(false),
        }
    }

    pub fn interrupt(&self) {
        self.interrupted.store(true, Ordering::Release);
    }

    pub fn resume(&self) {
        self.interrupted.store(false, Ordering::Release);
    }

    fn api_error(&self, action: &'static str, code: &str) -> AliyunError {
        let kind = match code {
            "InvalidInstanceId.NotFound" => ErrorKind::NotFound,
            "SignatureDoesNotMatch"
            | "IncompleteSignature"
            | "InvalidAccountStatus.NotEnoughBalance" => ErrorKind::Fatal,
            _ if code.starts_with("InvalidAccessKeyId") || code.starts_with("Forbidden") => {
                ErrorKind::Fatal
            }
            _ if code.starts_with("InvalidSystemDiskCategory") => ErrorKind::Disk,
            _ => ErrorKind::Other,
        };
        AliyunError::Api {
            action,
            code: self.scrub(code.into()),
            kind,
        }
    }

    fn scrub(&self, mut value: String) -> String {
        for secret in [
            &self.cfg.access_key_secret,
            &self.worker_token,
            &self.cfg.access_key_id,
        ] {
            if !secret.is_empty() {
                value = value.replace(secret, "[REDACTED]");
            }
        }
        value
    }

    fn rpc(&self, method: &str, action: &'static str, params: &[(&str, &str)]) -> Result<Value> {
        if self.interrupted.load(Ordering::Acquire) {
            return Err(AliyunError::Invalid("已中断 ECS 操作"));
        }
        let invalid = || AliyunError::Invalid("ECS 请求配置无效");
        let endpoint: Uri = self
            .cfg
            .endpoint
            .clone()
            .unwrap_or_else(|| format!("https://ecs.{}.aliyuncs.com", self.cfg.region_id))
            .parse()
            .map_err(|_| invalid())?;
        let scheme = endpoint
            .scheme_str()
            .filter(|s| matches!(*s, "http" | "https"))
            .ok_or_else(invalid)?;
        let host = endpoint.authority().ok_or_else(invalid)?.as_str();
        if host.contains('@') || endpoint.path() != "/" || endpoint.query().is_some() {
            return Err(invalid());
        }
        let query = canonical_query(params);
        let date = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let nonce = random_hex::<16>()?;
        let headers = headers(host, action, &date, &nonce);
        let (canonical, names) = canonical_request(method, &query, &headers);
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("{scheme}://{host}/?{query}"))
            .header(
                "Authorization",
                authorization(&self.cfg, &canonical, &names),
            )
            .header("Accept", "application/json");
        for (k, v) in headers {
            builder = builder.header(k, v);
        }
        let req = builder.body(()).map_err(|_| invalid())?;
        let mut response = self
            .agent
            .run(req)
            .map_err(|_| AliyunError::Invalid("ECS 请求失败或超时"))?;
        let status = response.status();
        let raw = response
            .body_mut()
            .read_to_vec()
            .map_err(|_| AliyunError::Invalid("无法读取 ECS 响应"))?;
        let body: Value =
            serde_json::from_slice(&raw).map_err(|_| AliyunError::Invalid("无效的 ECS 响应"))?;
        if action == "RunInstances" && status.is_server_error() {
            return Err(AliyunError::Invalid("ECS 创建结果待核实"));
        }
        if !status.is_success() || body["Code"].is_string() {
            let Some(code) = body["Code"].as_str() else {
                return Err(AliyunError::Invalid("ECS 请求失败，缺少错误代码"));
            };
            return Err(self.api_error(action, code));
        }
        Ok(body)
    }

    fn tags(&self) -> [(&'static str, &str); 4] {
        [
            ("Tag.1.Key", "qsuite:managed"),
            ("Tag.1.Value", "cloud-worker"),
            ("Tag.2.Key", "qsuite:cluster"),
            ("Tag.2.Value", &self.cfg.cluster_id),
        ]
    }

    pub fn describe_managed_instances(&self, op_id: Option<&str>) -> Result<Vec<CloudInstance>> {
        let mut instances = Vec::new();
        let mut expected_total: Option<u64> = None;
        for page in 1.. {
            let page = page.to_string();
            let mut params = self.tags().to_vec();
            if let Some(op_id) = op_id {
                params.extend([("Tag.3.Key", "qsuite:op_id"), ("Tag.3.Value", op_id)]);
            }
            params.extend([
                ("RegionId", self.cfg.region_id.as_str()),
                ("PageSize", "100"),
                ("PageNumber", &page),
            ]);
            let body = self.rpc("GET", "DescribeInstances", &params)?;
            let rows = body["Instances"]["Instance"]
                .as_array()
                .ok_or(AliyunError::Invalid("ECS 缺少实例列表"))?;
            let total = body["TotalCount"]
                .as_u64()
                .ok_or(AliyunError::Invalid("ECS 缺少实例总数"))?;
            if let Some(first_total) = expected_total {
                if total != first_total {
                    return Err(AliyunError::Invalid("ECS 分页总数变化，快照不完整"));
                }
            } else {
                expected_total = Some(total);
            }
            for row in rows {
                instances.push(CloudInstance::parse(row)?);
            }
            if instances.len() as u64 >= total {
                break;
            }
            if rows.is_empty() {
                return Err(AliyunError::Invalid("ECS 实例列表分页不完整"));
            }
        }
        if expected_total.is_some_and(|total| instances.len() as u64 != total) {
            return Err(AliyunError::Invalid("ECS 实例列表总数与实际返回不符"));
        }
        let mut ids = std::collections::HashSet::new();
        if instances.iter().any(|i| !ids.insert(&i.instance_id)) {
            return Err(AliyunError::Invalid("ECS 分页实例重复"));
        }
        Ok(instances)
    }

    pub fn resolve_image_id(&self, instance_type: &str) -> Result<String> {
        if let Some(id) = &self.cfg.image_id {
            return Ok(id.clone());
        }
        if let Some(id) = self.images.lock().unwrap().get(instance_type) {
            return Ok(id.clone());
        }
        let body = self.rpc(
            "GET",
            "DescribeImages",
            &[
                ("RegionId", &self.cfg.region_id),
                ("ImageOwnerAlias", "system"),
                ("OSType", "linux"),
                ("Architecture", "x86_64"),
                ("Status", "Available"),
                ("ActionType", "CreateEcs"),
                ("InstanceType", instance_type),
                ("PageSize", "100"),
            ],
        )?;
        let (_, _, id) = body["Images"]["Image"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|image| {
                let id = image["ImageId"].as_str().filter(|s| !s.is_empty())?;
                let names = [id, image["ImageName"].as_str().unwrap_or_default()]
                    .map(str::to_ascii_lowercase);
                let preferred = names
                    .iter()
                    .any(|n| n.starts_with("debian_12_") || n.starts_with("debian_13_"));
                names
                    .iter()
                    .any(|n| n.starts_with("debian_"))
                    .then(|| (preferred, timestamp(&image["CreationTime"]), id))
            })
            .max()
            .ok_or(AliyunError::NoImage)?;
        self.images
            .lock()
            .unwrap()
            .insert(instance_type.into(), id.into());
        Ok(id.into())
    }

    pub fn launch_worker(
        &self,
        allow_payg_fallback: bool,
        worker_port: u16,
        worker_token: &str,
        journal: &super::journal::Journal,
        instance_types: &[String],
    ) -> Result<LaunchedInstance> {
        let cfg = &self.cfg;
        let host_name = format!("qsuite-worker-{}", random_hex::<3>()?);
        let userdata = build_worker_userdata(cfg, &host_name, worker_port, worker_token)?;
        let size = cfg.system_disk_size_gb.to_string();
        let mut last = AliyunError::Invalid("无可用 ECS 规格或交换机");
        let mut saw_stock_shortage = false;
        let is_stock_error = |e: &AliyunError| {
            matches!(
                e,
                AliyunError::Api { code, .. }
                    if code.contains("NoStock")
                        || code.contains("StockNotEnough")
                        || code.contains("Insufficient")
            )
        };
        for (billing, strategy, tag) in [
            (CloudBillingKind::Spot, "SpotAsPriceGo", "spot"),
            (CloudBillingKind::PayAsYouGo, "NoSpot", "pay_as_you_go"),
        ] {
            if billing == CloudBillingKind::PayAsYouGo
                && (!allow_payg_fallback || !saw_stock_shortage)
            {
                break;
            }
            for ty in instance_types {
                let image = match self.resolve_image_id(ty) {
                    Ok(id) => id,
                    Err(e) if e.retry_candidate() => {
                        if billing == CloudBillingKind::Spot && is_stock_error(&e) {
                            saw_stock_shortage = true;
                        }
                        last = e;
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                for vswitch in &cfg.vswitch_ids {
                    let mut disk = cfg.system_disk_category.as_str();
                    loop {
                        let token = random_hex::<16>()?;
                        let mut params = self.tags().to_vec();
                        params.extend([
                            ("RegionId", cfg.region_id.as_str()),
                            ("InstanceType", ty),
                            ("VSwitchId", vswitch),
                            ("SecurityGroupId", &cfg.security_group_id),
                            ("ImageId", &image),
                            ("InstanceName", &host_name),
                            ("HostName", &host_name),
                            ("InstanceChargeType", "PostPaid"),
                            ("SpotStrategy", strategy),
                            ("InternetMaxBandwidthOut", "0"),
                            ("Amount", "1"),
                            ("MinAmount", "1"),
                            ("SystemDisk.Category", disk),
                            ("SystemDisk.Size", &size),
                            ("UserData", &userdata),
                            ("ClientToken", &token),
                            ("Tag.3.Key", "qsuite:billing"),
                            ("Tag.3.Value", tag),
                            ("Tag.4.Key", "qsuite:op_id"),
                            ("Tag.4.Value", &token),
                        ]);
                        let mut op = journal
                            .begin(&token, tag, ty, None)
                            .map_err(|_| AliyunError::Persistence)?;
                        let result = self.rpc("POST", "RunInstances", &params);
                        if let Err(e) = &result {
                            let status = if matches!(e, AliyunError::Api { .. }) {
                                "failed"
                            } else {
                                "pending"
                            };
                            journal
                                .finish(op.clone(), status, Some(e.to_string()))
                                .map_err(|_| AliyunError::Persistence)?;
                        }
                        match result {
                            Ok(body) => {
                                let instance_id = body["InstanceIdSets"]["InstanceIdSet"][0]
                                    .as_str()
                                    .filter(|s| !s.is_empty())
                                    .ok_or(AliyunError::Invalid("ECS 创建响应缺少实例 ID"))?;
                                op.cloud_instance_id = Some(instance_id.into());
                                journal
                                    .finish(op, "accepted", None)
                                    .map_err(|_| AliyunError::Persistence)?;
                                return Ok(LaunchedInstance {
                                    instance_id: instance_id.into(),
                                    host_name,
                                    instance_type: ty.clone(),
                                    vswitch_id: vswitch.clone(),
                                    billing,
                                });
                            }
                            Err(AliyunError::Api {
                                kind: ErrorKind::Disk,
                                ..
                            }) if disk == "cloud_essd" => {
                                disk = "cloud_efficiency";
                            }
                            Err(e) if e.retry_candidate() => {
                                if billing == CloudBillingKind::Spot && is_stock_error(&e) {
                                    saw_stock_shortage = true;
                                }
                                last = e;
                                break;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }
        Err(last)
    }

    pub fn validate_owned(&self, inst: &CloudInstance) -> Result<()> {
        if inst.instance_charge_type != "PostPaid" {
            return Err(AliyunError::SafetyGuardrail("计费方式不匹配"));
        }
        if inst.tags.get("qsuite:managed").map(String::as_str) != Some("cloud-worker") {
            return Err(AliyunError::SafetyGuardrail("缺少托管标记"));
        }
        if inst.tags.get("qsuite:cluster") != Some(&self.cfg.cluster_id) {
            return Err(AliyunError::SafetyGuardrail("集群不匹配"));
        }
        let master = self.cfg.master_private_ip.as_str();
        if inst.private_ip.as_deref() == Some(master)
            || inst
                .private_ip
                .as_ref()
                .and_then(|s| s.parse::<IpAddr>().ok())
                .is_some_and(|ip| Some(ip) == master.trim().parse().ok())
        {
            return Err(AliyunError::SafetyGuardrail("主节点地址"));
        }
        Ok(())
    }
    pub fn delete_managed_instance(&self, inst: &CloudInstance) -> Result<()> {
        self.validate_owned(inst)?;
        match self.rpc(
            "POST",
            "DeleteInstances",
            &[
                ("RegionId", &self.cfg.region_id),
                ("InstanceId.1", &inst.instance_id),
                ("Force", "true"),
                ("ForceStop", "true"),
            ],
        ) {
            Ok(_) => Ok(()),
            Err(AliyunError::Api {
                kind: ErrorKind::NotFound,
                ..
            }) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

const RUN_REMOTE_WORKER_SH: &str = include_str!("../../../../deploy/run-remote-worker.sh");
const RUN_REMOTE_WORKER_EOF: &str = "QSUITE_RUN_REMOTE_WORKER_EOF";
const CLOUD_INIT_RAW_LIMIT_BYTES: usize = 12 * 1024;
const CLOUD_INIT_B64_LIMIT_BYTES: usize = 16 * 1024;

fn build_worker_userdata(
    cfg: &AliyunAutoscalerConfig,
    name: &str,
    port: u16,
    token: &str,
) -> Result<String> {
    if port == 0 {
        return Err(AliyunError::Invalid("无效的工作节点端口"));
    }
    if name.is_empty()
        || name.len() > 63
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(AliyunError::Invalid("无效的工作节点主机名"));
    }
    if RUN_REMOTE_WORKER_SH
        .lines()
        .any(|line| line == RUN_REMOTE_WORKER_EOF)
    {
        return Err(AliyunError::Invalid("启动脚本包含保留分隔符"));
    }
    let ip = cfg
        .master_private_ip
        .trim()
        .parse::<IpAddr>()
        .map_err(|_| AliyunError::Invalid("无效的主节点内网地址"))?;
    let host = match ip {
        IpAddr::V4(_) => ip.to_string(),
        IpAddr::V6(_) => format!("[{ip}]"),
    };
    let image = format!("{host}:5000/qsuite-worker:latest");
    let token = serde_json::to_string(token).map_err(|_| AliyunError::Invalid("无效的节点令牌"))?;
    let script = format!(
        r#"#!/bin/bash
set -eu
install -d /etc/docker /etc/qsuite /var/cache/qworker/cas /var/cache/qworker/plugins
cat >/etc/docker/daemon.json <<'JSON'
{{"insecure-registries":["{host}:5000"],"log-driver":"json-file","log-opts":{{"max-size":"50m","max-file":"3"}}}}
JSON
if ! command -v docker >/dev/null 2>&1; then
  . /etc/os-release
  export DEBIAN_FRONTEND=noninteractive
  apt-get update
  apt-get install -y ca-certificates curl
  install -d -m 0755 /etc/apt/keyrings
  repo="http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${{ID}}"
  curl -fsSL --retry 3 "$repo/gpg" -o /etc/apt/keyrings/docker.asc
  chmod 0644 /etc/apt/keyrings/docker.asc
  echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] $repo ${{VERSION_CODENAME}} stable" >/etc/apt/sources.list.d/docker.list
  apt-get update
  apt-get install -y docker-ce docker-ce-cli containerd.io
fi
systemctl enable docker
systemctl restart docker
install -m 0600 /dev/null /etc/qsuite/qworker.toml
cat >/etc/qsuite/qworker.toml <<'TOML'
[node]
name = "{name}"
master = "{host}:{port}"
auth_token = {token}
[cas]
cache_dir = "/var/cache/qworker/cas"
max_cache_gb = {cache}
TOML
install -m 0644 /dev/null /etc/qsuite/qworker.env
cat >/etc/qsuite/qworker.env <<'ENV'
MASTER_PRIVATE_IP={host}
QWORKER_IMAGE={image}
QWORKER_CONFIG=/etc/qsuite/qworker.toml
QWORKER_CACHE_DIR=/var/cache/qworker
QWORKER_STOP_TIMEOUT=300
ENV
cat >/usr/local/bin/run-remote-worker.sh <<'{RUN_REMOTE_WORKER_EOF}'
{RUN_REMOTE_WORKER_SH}{RUN_REMOTE_WORKER_EOF}
chmod 0755 /usr/local/bin/run-remote-worker.sh
cat >/etc/systemd/system/qworker.service <<'UNIT'
[Unit]
After=docker.service network-online.target
Requires=docker.service
[Service]
EnvironmentFile=/etc/qsuite/qworker.env
ExecStart=/usr/local/bin/run-remote-worker.sh
ExecStop=-/usr/bin/docker stop -t 300 qworker
TimeoutStopSec=310
Restart=on-failure
RestartPreventExitStatus=1
RestartSec=5
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now qworker.service
"#,
        cache = cfg.cas_max_cache_gb
    );
    if script.len() > CLOUD_INIT_RAW_LIMIT_BYTES {
        return Err(AliyunError::Invalid("cloud-init 脚本超过原始体积上限"));
    }
    let encoded = STANDARD.encode(script);
    if encoded.len() > CLOUD_INIT_B64_LIMIT_BYTES {
        return Err(AliyunError::Invalid("cloud-init 脚本超过编码体积上限"));
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> AliyunAutoscalerConfig {
        AliyunAutoscalerConfig {
            access_key_id: "test-id".into(),
            access_key_secret: "test-secret".into(),
            master_private_ip: "10.0.0.1".into(),
            endpoint: Some("http://127.0.0.1:1".into()),
            ..Default::default()
        }
    }

    #[test]
    fn acs3_reference_signature() {
        assert_eq!(
            canonical_query(&[("z", "azAZ09-_.~ */+"), ("中", "&=")]),
            "%E4%B8%AD=%26%3D&z=azAZ09-_.~%20%2A%2F%2B"
        );
        let query = canonical_query(&[("b", " "), ("a", "~"), ("a", "*")]);
        assert_eq!(query, "a=%2A&a=~&b=%20");
        let fields = headers(
            "127.0.0.1:12345",
            " DescribeInstances ",
            "2026-12-14T15:00:00Z",
            "0123456789abcdef0123456789abcdef",
        );
        let (request, names) = canonical_request("GET", &query, &fields);
        assert_eq!(
            names,
            "host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version"
        );
        assert_eq!(
            request,
            format!(
                "GET\n/\n{query}\nhost:127.0.0.1:12345\nx-acs-action:DescribeInstances\nx-acs-content-sha256:{EMPTY_HASH}\nx-acs-date:2026-12-14T15:00:00Z\nx-acs-signature-nonce:0123456789abcdef0123456789abcdef\nx-acs-version:2014-05-26\n\n{names}\n{EMPTY_HASH}"
            )
        );
        assert_eq!(
            authorization(&config(), &request, &names),
            format!(
                "ACS3-HMAC-SHA256 Credential=test-id,SignedHeaders={names},Signature=e6ebcc5d6fc34b64517f2f4a9dab8f3d067c7c207d9c2b08358bf05f5c6eff8b"
            )
        );
    }

    #[test]
    fn credentials_are_redacted() {
        let cfg = config();
        let debug = format!("{cfg:?}");
        assert_eq!(debug.matches("[REDACTED]").count(), 2);
        assert!(!debug.contains("test-id") && !debug.contains("test-secret"));
        let client = AliyunEcsClient::new(cfg, "worker-token".into());
        let error = client.api_error("RunInstances", "test-secret worker-token");
        assert!(error.to_string().contains("[REDACTED] [REDACTED]"));
    }

    #[test]
    fn worker_bootstrap_and_capacity() {
        for (ty, cpu) in [
            ("ecs.a.small", 1),
            ("ecs.a.medium", 2),
            ("ecs.c.large", 2),
            ("ecs.c.xlarge", 4),
            ("ecs.c.8xlarge", 32),
            ("unknown", 16),
        ] {
            assert_eq!(super::super::infer_instance_vcpus(ty), cpu);
        }
        let token = r#"a'b"$hello\x"#;
        let data = build_worker_userdata(&config(), "qsuite-worker-abcdef", 7879, token).unwrap();
        assert!(data.len() <= CLOUD_INIT_B64_LIMIT_BYTES);
        let script = String::from_utf8(STANDARD.decode(data).unwrap()).unwrap();
        assert!(script.len() <= CLOUD_INIT_RAW_LIMIT_BYTES);
        let (start, rest) = script
            .split_once("if ! command -v docker >/dev/null 2>&1; then")
            .unwrap();
        let (install, fast) = rest.split_once("\nfi\n").unwrap();
        assert!(!start.contains("apt-get") && !fast.contains("apt-get"));
        assert!(install.contains("http://mirrors.cloud.aliyuncs.com/docker-ce/linux/${ID}"));
        assert!(install.contains("docker-ce docker-ce-cli containerd.io"));
        let raw = fast
            .split_once("<<'TOML'\n")
            .unwrap()
            .1
            .split_once("\nTOML")
            .unwrap()
            .0;
        let file: toml::Value = toml::from_str(raw).unwrap();
        assert_eq!(file["node"]["auth_token"].as_str(), Some(token));
        assert_eq!(file["node"]["master"].as_str(), Some("10.0.0.1:7879"));
        assert_eq!(file["cas"]["max_cache_gb"].as_integer(), Some(20));
        let env_block = fast
            .split_once("<<'ENV'\n")
            .unwrap()
            .1
            .split_once("\nENV")
            .unwrap()
            .0;
        assert!(env_block.contains("QWORKER_IMAGE=10.0.0.1:5000/qsuite-worker:latest"));
        assert!(!env_block.contains(token));
        let embedded = fast
            .split_once(&format!("<<'{RUN_REMOTE_WORKER_EOF}'\n"))
            .unwrap()
            .1
            .split_once(&format!("\n{RUN_REMOTE_WORKER_EOF}"))
            .unwrap()
            .0;
        assert_eq!(embedded, RUN_REMOTE_WORKER_SH.trim_end_matches('\n'));
        assert!(!embedded.contains(token));
        assert!(script.contains("/var/cache/qworker/plugins"));
        for part in [
            "0600",
            "EnvironmentFile=/etc/qsuite/qworker.env",
            "RestartPreventExitStatus=1",
            "docker pull",
            "--network host --stop-timeout \"${QWORKER_STOP_TIMEOUT}\"",
            "\"${code}\" -eq 0",
            "\"${code}\" -eq 1",
            "\"${code}\" -eq 75",
            "enable --now qworker.service",
        ] {
            assert!(fast.contains(part), "missing {part:?}");
        }
        assert!(build_worker_userdata(&config(), "bad_host", 7879, token).is_err());
        assert!(build_worker_userdata(&config(), "qsuite-worker-abcdef", 0, token).is_err());
    }

    #[test]
    fn deletion_requires_all_guards_before_transport() {
        let client = AliyunEcsClient::new(config(), "worker-token".into());
        let base = CloudInstance {
            instance_charge_type: "PostPaid".into(),
            private_ip: Some("10.0.0.2".into()),
            tags: client
                .tags()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|p| (p[0].1.into(), p[1].1.into()))
                .collect(),
            ..Default::default()
        };
        for n in 0..6 {
            let mut i = base.clone();
            match n {
                0 => i.instance_charge_type = "PrePaid".into(),
                1 => {
                    i.tags.remove("qsuite:managed");
                }
                2 => {
                    i.tags.remove("qsuite:cluster");
                }
                3 => {
                    i.tags.insert("qsuite:managed".into(), "other".into());
                }
                4 => {
                    i.tags.insert("qsuite:cluster".into(), "other".into());
                }
                _ => i.private_ip = Some("10.0.0.1".into()),
            }
            assert!(matches!(
                client.delete_managed_instance(&i),
                Err(AliyunError::SafetyGuardrail(_))
            ));
        }
        assert_eq!(
            timestamp(&Value::from("2026-12-14T15:00Z")).unwrap(),
            timestamp(&Value::from("2026-12-14T15:00:00Z")).unwrap()
        );
    }
}
