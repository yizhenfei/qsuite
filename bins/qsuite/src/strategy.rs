use crate::*;
#[derive(Subcommand)]
pub enum Strategy {
    Templates,
    Init {
        dir: PathBuf,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        template: Option<String>,
    },
    Push {
        path: PathBuf,
        #[arg(long)]
        compile: bool,
        #[arg(long)]
        force_compile: bool,
        #[arg(long)]
        wait: bool,
    },
    Pull {
        target: String,
        dir: PathBuf,
    },
    /// Run pure local validation, offline cargo check, MockContext smoke test, and slot checks.
    Check {
        path: PathBuf,
        #[arg(long)]
        no_smoke: bool,
    },
    List {
        #[arg(long)]
        market: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
    },
    Show {
        target: String,
    },
    Build {
        target: String,
        build_id: i64,
    },
}
impl Strategy {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::Templates => c.get("strategy-templates"),
            Self::Init {
                dir,
                name,
                template,
            } => {
                let v = c.get("strategy-templates")?;
                let templates = v.as_array().ok_or("expected templates")?;
                let t = match template {
                    Some(k) => templates.iter().find(|t| t["key"] == k),
                    None => templates
                        .iter()
                        .find(|t| t["is_default"] == true)
                        .or(templates.first()),
                }
                .ok_or("unknown strategy template")?;
                let name = name
                    .or_else(|| dir.file_name()?.to_str().map(String::from))
                    .ok_or("specify --name")?;
                write_strategy(&dir, &c.cfg.sdk, &name, t)
            }
            Self::Pull { target, dir } => {
                let v = c.get(&format!("strategies/{}", encode(&target)))?;
                let s = v.get("strategy").unwrap_or(&v);
                write_strategy(&dir, &c.cfg.sdk, required(s, "name")?, s)
            }
            Self::Check { path, no_smoke } => check_local(&c.cfg.sdk, path, no_smoke),
            Self::Push {
                path,
                compile,
                force_compile,
                wait,
            } => {
                if wait && !compile && !force_compile {
                    return Err(CliError::invalid_argument(
                        "--wait requires --compile or --force-compile",
                    )
                    .into());
                }
                push(c, path, compile || force_compile, force_compile, wait)
            }
            Self::List {
                market,
                status,
                q,
                limit,
            } => c.get(&query(
                "strategies",
                json!({ "market": market, "status": status, "q": q, "limit": limit }),
            )),
            Self::Show { target } => c.get(&format!("strategies/{}", encode(&target))),
            Self::Build { target, build_id } => {
                c.get(&format!("strategies/{}/builds/{build_id}", encode(&target)))
            }
        }
    }
}
fn relative(dir: &Path, sdk: &Path) -> Result<PathBuf> {
    let dir = dir.canonicalize()?;
    let sdk = sdk.canonicalize().unwrap_or_else(|_| sdk.into());
    let shared = dir
        .components()
        .zip(sdk.components())
        .take_while(|(a, b)| a == b)
        .count();
    if shared == 0 {
        return Ok(sdk);
    }
    let mut path = PathBuf::new();
    for _ in dir.components().skip(shared) {
        path.push("..")
    }
    path.extend(sdk.components().skip(shared));
    Ok(path)
}
fn write_strategy(dir: &Path, sdk: &Path, name: &str, s: &Value) -> Result<Value> {
    let source = required(s, "source_code")?;
    let mut metadata = json!({
        "market": s["market"].as_str().unwrap_or("cn_a"),
        "name": name,
        "description": s["description"].as_str().unwrap_or_default(),
        "source": "strategy.rs"
    });
    metadata["factor_slots"] = s.get("factor_slots").cloned().unwrap_or(json!([]));
    let manifest = toml::to_string_pretty(&metadata)?;
    fs::create_dir_all(dir)?;
    let cargo = toml::to_string_pretty(&json!({
    "package":{"name":"qsuite-local-strategy","version":"0.1.0","edition":"2024"},
    "lib":{"path":"strategy.rs","crate-type":["cdylib"]},
    "dependencies":{"qsuite-strategy-sdk":{"path":relative(dir,sdk)?}},
    "workspace":{}
    }))?;
    for file in ["strategy.toml", "strategy.rs", "Cargo.toml"] {
        if dir.join(file).try_exists()? {
            return Err(format!("{} already exists", dir.join(file).display()).into());
        }
    }
    fs::write(dir.join("strategy.toml"), manifest)?;
    fs::write(dir.join("strategy.rs"), source)?;
    fs::write(dir.join("Cargo.toml"), cargo)?;
    Ok(metadata)
}
fn verify_build_signature(build: &Value, strategy: &Value, sha: &str) -> Result<()> {
    let status = build
        .get("status")
        .and_then(Value::as_str)
        .or_else(|| strategy.get("last_compile_status").and_then(Value::as_str))
        .unwrap_or_default();
    if !matches!(status, "succeeded" | "completed" | "ready") {
        let diag = build
            .get("diagnostics")
            .or_else(|| strategy.get("last_diagnostics"))
            .map(scalar)
            .unwrap_or_default();
        return Err(CliError::task_error(
            "task_failed",
            format!("strategy build did not succeed (status={status}): {diag}"),
            build.get("id").map(scalar),
            Some(status.to_owned()),
        )
        .into());
    }
    if build["source_sha256"].as_str() != Some(sha) {
        return Err(CliError::invalid_response(
            "compiled build source_sha256 does not match pushed strategy",
        )
        .into());
    }
    if build.get("factor_slots").is_some() && build["factor_slots"] != strategy["factor_slots"] {
        return Err(CliError::invalid_response(
            "compiled build factor_slots do not match pushed strategy",
        )
        .into());
    }
    Ok(())
}

fn push(c: &Client, path: PathBuf, compile: bool, force: bool, wait: bool) -> Result<Value> {
    let path = if path.is_dir() {
        path.join("strategy.toml")
    } else {
        path
    };
    let s: Value = toml::from_str(&fs::read_to_string(&path)?)?;
    if s.get("param_specs").is_some() {
        return Err(CliError::invalid_argument(
            "strategy.toml 不再允许手写 [[param_specs]]；请使用 #[derive(StrategyParams)] 在 Rust 源码中声明并删除该段落",
        )
        .into());
    }
    let name = required(&s, "name")?;
    let source = fs::read_to_string(
        path.parent()
            .unwrap()
            .join(s["source"].as_str().unwrap_or("strategy.rs")),
    )?;
    let sha = project::hash(&source);
    let body = compact(json!({
        "market": s["market"].as_str().unwrap_or("cn_a"),
        "name": name,
        "description": s["description"],
        "source_code": source,
        "factor_slots": s["factor_slots"]
    }));
    let path = format!("strategies/{}", encode(name));
    let detail = match c.get(&path) {
        Ok(_) => c.put(&path, body)?,
        Err(e)
            if e.downcast_ref::<HttpError>()
                .is_some_and(|e| e.status == 404) =>
        {
            c.post("strategies", body)?
        }
        Err(e) => return Err(e),
    };
    if !compile {
        return Ok(detail);
    }
    let build = &detail["latest_build"];
    if !force
        && detail["strategy"]["last_compile_status"] == "succeeded"
        && build["source_sha256"] == sha
        && build["factor_slots"] == detail["strategy"]["factor_slots"]
    {
        if wait {
            verify_build_signature(build, &detail["strategy"], &sha)?;
        }
        return Ok(json!({"reused":true,"build":build,"strategy":detail}));
    }
    let result = c.post(&format!("{path}/compile"), json!({}))?;
    let strategy = &result["strategy"];
    let mut build = result["latest_build"].clone();
    let compile_status = strategy["last_compile_status"].as_str().unwrap_or_default();
    if wait
        && matches!(
            build["status"].as_str(),
            Some("queued" | "running" | "pending" | "compiling" | "submitted")
        )
    {
        let build_id = id(&build, "id")?;
        build = c.poll(&format!("{path}/builds/{build_id}"), build)?;
    } else if compile_status != "succeeded" {
        return Err(CliError::task_error(
            "task_failed",
            format!(
                "compile failed: {} {}",
                strategy["last_diagnostics"],
                scalar(&strategy["last_compile_output"])
            ),
            build.get("id").map(scalar),
            Some(compile_status.to_owned()),
        )
        .into());
    }
    if wait {
        verify_build_signature(&build, strategy, &sha)?;
    } else if build["source_sha256"] != sha {
        return Err(
            CliError::invalid_response("compiled source does not match pushed strategy").into(),
        );
    }
    Ok(json!({"reused":false,"build":build,"strategy":result}))
}

fn valid_slot_name(slot: &str) -> bool {
    slot.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && slot.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// 扫描源码中的 `.factor("...")` / `.factors("...")` 字面量调用（跳过注释）。
pub(crate) fn scan_factor_slot_literals(source: &str) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    let bytes = source.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // 跳过行注释
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'/') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // 跳过块注释
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i += 2;
            continue;
        }
        for needle in [".factors(", ".factor("] {
            if bytes[i..].starts_with(needle.as_bytes()) {
                let mut j = i + needle.len();
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if bytes.get(j) == Some(&b'"') {
                    j += 1;
                    let start = j;
                    while j < bytes.len() && bytes[j] != b'"' && bytes[j] != b'\n' {
                        if bytes[j] == b'\\' {
                            j += 2;
                            continue;
                        }
                        j += 1;
                    }
                    if bytes.get(j) == Some(&b'"')
                        && let Ok(slot) = std::str::from_utf8(&bytes[start..j])
                        && !slot.is_empty()
                    {
                        out.insert(slot.to_owned());
                    }
                }
                break;
            }
        }
        i += 1;
    }
    out
}

fn contains_unsafe_code(source: &str) -> bool {
    let bytes = source.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'/') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                if bytes[i] == b'\\' {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            i += 1;
            continue;
        }
        if bytes[i..].starts_with(b"unsafe") {
            let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let next_idx = i + 6;
            let next_ok = next_idx >= bytes.len()
                || !(bytes[next_idx].is_ascii_alphanumeric() || bytes[next_idx] == b'_');
            if prev_ok && next_ok {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn resolve_local_sdk(strategy_dir: &Path, sdk_hint: &Path) -> Result<PathBuf> {
    let cargo_toml = strategy_dir.join("Cargo.toml");
    if cargo_toml.is_file()
        && let Ok(text) = fs::read_to_string(&cargo_toml)
        && let Ok(doc) = toml::from_str::<Value>(&text)
        && let Some(raw_path) = doc["dependencies"]["qsuite-strategy-sdk"]["path"].as_str()
    {
        let candidate = strategy_dir.join(raw_path);
        if candidate.is_dir() {
            return Ok(candidate.canonicalize()?);
        }
    }
    if sdk_hint.is_dir() {
        return Ok(sdk_hint.canonicalize()?);
    }
    Err(CliError::configuration(format!(
        "local strategy SDK not found (checked {} and {}); run `qsuite sdk sync`",
        cargo_toml.display(),
        sdk_hint.display()
    ))
    .into())
}

fn check_cache_root() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("qsuite/strategy-check");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(".cache/qsuite/strategy-check");
    }
    std::env::temp_dir().join("qsuite-strategy-check")
}

fn check_local(sdk_hint: &Path, input_path: PathBuf, no_smoke: bool) -> Result<Value> {
    let manifest_path = if input_path.is_dir() {
        input_path.join("strategy.toml")
    } else {
        input_path
    };
    if !manifest_path.is_file() {
        return Err(CliError::invalid_argument(format!(
            "strategy manifest not found: {}",
            manifest_path.display()
        ))
        .into());
    }
    let strategy_dir = manifest_path
        .parent()
        .ok_or_else(|| CliError::invalid_argument("invalid strategy manifest path"))?;
    let manifest: Value = toml::from_str(&fs::read_to_string(&manifest_path)?)
        .map_err(|e| CliError::invalid_argument(format!("invalid strategy.toml: {e}")))?;
    if manifest.get("param_specs").is_some() {
        return Err(CliError::invalid_argument(
            "strategy.toml 不再允许手写 [[param_specs]]；请使用 #[derive(StrategyParams)] 在 Rust 源码中声明并删除该段落",
        )
        .into());
    }
    let name = required(&manifest, "name")?;
    if name.trim().is_empty() || name.chars().count() > 128 || name.chars().all(char::is_numeric) {
        return Err(CliError::invalid_argument(
            "strategy name must contain 1..=128 characters and cannot be numeric",
        )
        .into());
    }
    let market = manifest["market"].as_str().unwrap_or("cn_a");
    if !matches!(market, "cn_a" | "crypto") {
        return Err(CliError::invalid_argument(format!(
            "unsupported strategy market '{market}' (expected cn_a or crypto)"
        ))
        .into());
    }
    let mut declared_slots = Vec::<String>::new();
    let mut slot_set = std::collections::BTreeSet::<String>::new();
    if let Some(arr) = manifest.get("factor_slots") {
        let items = arr
            .as_array()
            .ok_or_else(|| CliError::invalid_argument("factor_slots must be an array"))?;
        for item in items {
            let slot = item["slot"].as_str().map(str::trim).ok_or_else(|| {
                CliError::invalid_argument("factor_slots[].slot must be a string")
            })?;
            if !valid_slot_name(slot) || !slot_set.insert(slot.to_owned()) {
                return Err(CliError::invalid_argument(format!(
                    "invalid or duplicate factor slot '{slot}'"
                ))
                .into());
            }
            declared_slots.push(slot.to_owned());
        }
    }

    let source_rel = manifest["source"].as_str().unwrap_or("strategy.rs");
    let source_path = strategy_dir.join(source_rel);
    if !source_path.is_file() {
        return Err(CliError::invalid_argument(format!(
            "strategy source file not found: {}",
            source_path.display()
        ))
        .into());
    }
    let source = fs::read_to_string(&source_path)?;
    if source.trim().is_empty() || source.len() > 256 * 1024 {
        return Err(CliError::invalid_argument(
            "strategy source must contain 1..=262144 bytes of nonblank code",
        )
        .into());
    }
    if contains_unsafe_code(&source) {
        return Err(
            CliError::invalid_argument("strategy source must not contain `unsafe` code").into(),
        );
    }

    let sdk_dir = resolve_local_sdk(strategy_dir, sdk_hint)?;
    let has_macros = sdk_dir.join("macros/Cargo.toml").is_file()
        || sdk_dir
            .join("../qsuite-strategy-sdk-macros/Cargo.toml")
            .is_file();
    if !sdk_dir.join("src/mock.rs").is_file() || !has_macros {
        return Err(CliError::configuration(format!(
            "local SDK at {} is outdated (missing ABI v4 mock/macros); run `qsuite sdk sync`",
            sdk_dir.display()
        ))
        .into());
    }
    let source_sha256 = project::hash(&source);
    let static_slots = scan_factor_slot_literals(&source);

    let cache_root = check_cache_root();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let work_dir = cache_root
        .join("work")
        .join(format!("run-{}-{nanos}", std::process::id()));
    let target_dir = cache_root.join("target");
    fs::create_dir_all(work_dir.join("src"))?;
    fs::create_dir_all(&target_dir)?;

    struct CleanupDir(PathBuf);
    impl Drop for CleanupDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = CleanupDir(work_dir.clone());

    let cargo_toml = format!(
        r#"[package]
name = "qsuite_strategy_check"
version = "0.1.0"
edition = "2024"

[workspace]

[lib]
name = "qsuite_strategy_check"
path = "src/lib.rs"

[[bin]]
name = "qsuite_strategy_check_runner"
path = "src/main.rs"

[dependencies]
qsuite-strategy-sdk = {{ path = {sdk_dir:?} }}

[lints.rust]
unsafe_code = "deny"
"#
    );
    fs::write(work_dir.join("Cargo.toml"), cargo_toml)?;
    fs::write(work_dir.join("src/lib.rs"), &source)?;

    let slot_lits = declared_slots
        .iter()
        .map(|s| format!("{s:?}"))
        .collect::<Vec<_>>()
        .join(", ");

    // Step 1: compile check (offline)
    let mut check_cmd = std::process::Command::new("cargo");
    check_cmd
        .current_dir(&work_dir)
        .args(["check", "--lib", "--offline", "--color", "never"])
        .env("CARGO_TARGET_DIR", &target_dir)
        .env("CARGO_NET_OFFLINE", "true");
    let check_out = check_cmd.output()?;
    if !check_out.status.success() {
        return Err(CliError::task_error(
            "compile_failed",
            format!(
                "cargo check failed:\n{}",
                String::from_utf8_lossy(&check_out.stderr)
            ),
            None,
            None,
        )
        .into());
    }

    let mut warnings = Vec::<String>::new();
    let mut queried_slots = std::collections::BTreeSet::<String>::new();
    let mut smoke_json = Value::Null;
    let mut param_specs_val = json!([]);
    let mut meta_val = json!({"name": name, "version": "", "description": ""});
    let mut user_tests_passed: Option<bool> = None;

    if !no_smoke {
        let bin_rs = format!(
            r#"use qsuite_strategy_sdk::ffi::{{FfiErrorOut, FfiMetaOut, FfiStr}};
use qsuite_strategy_sdk::mock::MockContext;

unsafe extern "C" fn capture_specs(out: *mut std::ffi::c_void, s: FfiStr) {{
    unsafe {{
        *out.cast::<String>() = s.as_str().to_owned();
    }}
}}

fn main() {{
    let desc = qsuite_strategy_check::qbt_plugin_entry();
    let state = (desc.create)();
    if state.is_null() {{
        eprintln!("strategy create() returned null or panicked");
        std::process::exit(1);
    }}
    let mut meta = std::mem::MaybeUninit::<FfiMetaOut>::uninit();
    let meta = unsafe {{
        (desc.metadata)(state, meta.as_mut_ptr());
        meta.assume_init()
    }};
    let name = std::str::from_utf8(&meta.name[..meta.name_len]).unwrap_or_default().to_owned();
    let version = std::str::from_utf8(&meta.version[..meta.version_len]).unwrap_or_default().to_owned();
    let description = std::str::from_utf8(&meta.description[..meta.description_len]).unwrap_or_default().to_owned();
    let mut specs_json = String::from("[]");
    let code = unsafe {{ (desc.param_specs)(state, capture_specs, std::ptr::from_mut(&mut specs_json).cast()) }};
    if code != 0 {{
        eprintln!("strategy param_specs() failed with code {{code}}");
        std::process::exit(1);
    }}
    let _ = FfiErrorOut {{ buf: [0; 512], len: 0 }};
    let _ = MockContext::synthetic({market:?}, &[{slot_lits}]);
    println!("QSUITE_CHECK_META_NAME:{{name}}");
    println!("QSUITE_CHECK_META_VER:{{version}}");
    println!("QSUITE_CHECK_META_DESC:{{description}}");
    println!("QSUITE_CHECK_SPECS:{{specs_json}}");
    unsafe {{ (desc.destroy)(state) }};
}}
"#
        );
        // Allow runner binary to use unsafe strictly to call the C ABI plugin descriptor inside temp work crate.
        let runner_manifest = format!(
            r#"[package]
name = "qsuite_strategy_check"
version = "0.1.0"
edition = "2024"

[workspace]

[lib]
name = "qsuite_strategy_check"
path = "src/lib.rs"

[[bin]]
name = "qsuite_strategy_check_runner"
path = "src/main.rs"

[dependencies]
qsuite-strategy-sdk = {{ path = {sdk_dir:?} }}
"#
        );
        fs::write(work_dir.join("Cargo.toml"), runner_manifest)?;
        fs::write(work_dir.join("src/main.rs"), bin_rs)?;

        let run_out = std::process::Command::new("cargo")
            .current_dir(&work_dir)
            .args([
                "run",
                "--bin",
                "qsuite_strategy_check_runner",
                "--offline",
                "--color",
                "never",
            ])
            .env("CARGO_TARGET_DIR", &target_dir)
            .env("CARGO_NET_OFFLINE", "true")
            .output()?;
        if !run_out.status.success() {
            return Err(CliError::task_error(
                "smoke_failed",
                format!(
                    "local strategy smoke runner failed:\n{}",
                    String::from_utf8_lossy(&run_out.stderr)
                ),
                None,
                None,
            )
            .into());
        }
        let stdout = String::from_utf8_lossy(&run_out.stdout);
        let mut m_name = String::new();
        let mut m_ver = String::new();
        let mut m_desc = String::new();
        for line in stdout.lines() {
            if let Some(v) = line.strip_prefix("QSUITE_CHECK_META_NAME:") {
                m_name = v.to_owned();
            } else if let Some(v) = line.strip_prefix("QSUITE_CHECK_META_VER:") {
                m_ver = v.to_owned();
            } else if let Some(v) = line.strip_prefix("QSUITE_CHECK_META_DESC:") {
                m_desc = v.to_owned();
            } else if let Some(v) = line.strip_prefix("QSUITE_CHECK_SPECS:") {
                param_specs_val = serde_json::from_str(v).unwrap_or_else(|_| json!([]));
            }
        }
        meta_val = json!({"name": m_name, "version": m_ver, "description": m_desc});

        // Append auto-generated MockContext full-lifecycle smoke test if strategy calls export_strategy!(T).
        let smoke_target = extract_exported_strategy_type(&source);
        if let Some(ty) = smoke_target {
            let test_lib = format!(
                "{source}\n\n#[test]\nfn __qsuite_local_mock_smoke() {{\n\
                     let summary = ::qsuite_strategy_sdk::mock::run_smoke::<{ty}>({market:?}, &[{slot_lits}])\n\
                         .expect(\"MockContext smoke test failed\");\n\
                     println!(\"QSUITE_SMOKE_SUMMARY:{{}}|{{}}|{{}}|{{}}\", summary.days, summary.orders_submitted, summary.logs_emitted, summary.queried_slots.join(\",\"));\n\
                 }}\n"
            );
            fs::write(work_dir.join("src/lib.rs"), test_lib)?;
            let test_out = std::process::Command::new("cargo")
                .current_dir(&work_dir)
                .args([
                    "test",
                    "--lib",
                    "--offline",
                    "--color",
                    "never",
                    "--",
                    "--nocapture",
                ])
                .env("CARGO_TARGET_DIR", &target_dir)
                .env("CARGO_NET_OFFLINE", "true")
                .output()?;
            if !test_out.status.success() {
                return Err(CliError::task_error(
                    "smoke_failed",
                    format!(
                        "MockContext smoke / unit tests failed:\n{}\n{}",
                        String::from_utf8_lossy(&test_out.stdout),
                        String::from_utf8_lossy(&test_out.stderr)
                    ),
                    None,
                    None,
                )
                .into());
            }
            user_tests_passed = Some(true);
            for line in String::from_utf8_lossy(&test_out.stdout).lines() {
                if let Some(payload) = line.strip_prefix("QSUITE_SMOKE_SUMMARY:") {
                    let parts: Vec<&str> = payload.splitn(4, '|').collect();
                    if parts.len() == 4 {
                        let days = parts[0].parse::<usize>().unwrap_or(3);
                        let orders = parts[1].parse::<usize>().unwrap_or(0);
                        let logs = parts[2].parse::<usize>().unwrap_or(0);
                        let slots: Vec<String> = parts[3]
                            .split(',')
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .collect();
                        for s in &slots {
                            queried_slots.insert(s.clone());
                        }
                        smoke_json = json!({
                            "days": days,
                            "orders_submitted": orders,
                            "logs_emitted": logs,
                            "queried_slots": slots,
                        });
                    }
                }
            }
        } else if source.contains("#[test]") || source.contains("#[cfg(test)]") {
            let test_out = std::process::Command::new("cargo")
                .current_dir(&work_dir)
                .args(["test", "--lib", "--offline", "--color", "never"])
                .env("CARGO_TARGET_DIR", &target_dir)
                .env("CARGO_NET_OFFLINE", "true")
                .output()?;
            if !test_out.status.success() {
                return Err(CliError::task_error(
                    "tests_failed",
                    format!(
                        "strategy unit tests failed:\n{}\n{}",
                        String::from_utf8_lossy(&test_out.stdout),
                        String::from_utf8_lossy(&test_out.stderr)
                    ),
                    None,
                    None,
                )
                .into());
            }
            user_tests_passed = Some(true);
        }
    }

    // Factor slot consistency check (static literals U runtime MockContext queries)
    let mut all_queried = static_slots.clone();
    all_queried.extend(queried_slots);
    let undeclared: Vec<&String> = all_queried
        .iter()
        .filter(|s| !slot_set.contains(s.as_str()))
        .collect();
    if !undeclared.is_empty() {
        return Err(CliError::invalid_argument(format!(
            "strategy queries undeclared factor slot(s): {}",
            undeclared
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .into());
    }
    for declared in &declared_slots {
        if !all_queried.contains(declared) {
            warnings.push(format!(
                "factor slot '{declared}' is declared in strategy.toml but was not queried"
            ));
        }
    }

    Ok(json!({
        "ok": true,
        "name": name,
        "market": market,
        "source_sha256": source_sha256,
        "metadata": meta_val,
        "param_specs": param_specs_val,
        "factor_slots": declared_slots,
        "smoke": smoke_json,
        "user_tests_passed": user_tests_passed,
        "warnings": warnings,
    }))
}

fn extract_exported_strategy_type(source: &str) -> Option<String> {
    let idx = source.find("export_strategy!(")?;
    let rest = &source[idx + "export_strategy!(".len()..];
    let end = rest.find(')')?;
    let ty = rest[..end].trim().trim_end_matches(',').trim();
    if ty.is_empty() {
        None
    } else {
        Some(ty.to_owned())
    }
}

pub fn check_table(v: &Value) -> String {
    use std::fmt::Write;
    let mut out = format!(
        "strategy check: OK ({}, market={})\n",
        v["name"].as_str().unwrap_or("—"),
        v["market"].as_str().unwrap_or("—"),
    );
    if let Some(m) = v["metadata"].as_object()
        && let Some(ver) = m.get("version").and_then(Value::as_str)
        && !ver.is_empty()
    {
        let _ = writeln!(
            out,
            "metadata: {} v{} — {}",
            m.get("name").and_then(Value::as_str).unwrap_or("—"),
            ver,
            m.get("description").and_then(Value::as_str).unwrap_or("")
        );
    }
    let _ = writeln!(
        out,
        "source_sha256: {}",
        v["source_sha256"].as_str().unwrap_or("—")
    );
    if let Some(specs) = v["param_specs"].as_array() {
        let _ = writeln!(out, "params ({}):", specs.len());
        for s in specs {
            let range = s["range"].as_str().unwrap_or("");
            let extra = if !range.is_empty() {
                format!(" [{range}]")
            } else if let Some(cs) = s["choices"].as_array() {
                let list: Vec<&str> = cs.iter().filter_map(Value::as_str).collect();
                format!(" [{}]", list.join("|"))
            } else {
                String::new()
            };
            let _ = writeln!(
                out,
                "  - {}: {} = {}{}  # {}",
                s["key"].as_str().unwrap_or("—"),
                s["value_type"].as_str().unwrap_or("any"),
                s["default_value"].as_str().unwrap_or("—"),
                extra,
                s["description"].as_str().unwrap_or(""),
            );
        }
    }
    if let Some(smoke) = v["smoke"].as_object() {
        let _ = writeln!(
            out,
            "smoke: {} days, {} orders, {} logs, queried_slots={}",
            smoke.get("days").and_then(Value::as_u64).unwrap_or(0),
            smoke
                .get("orders_submitted")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            smoke
                .get("logs_emitted")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            smoke.get("queried_slots").unwrap_or(&json!([])),
        );
    }
    if let Some(ws) = v["warnings"].as_array() {
        for w in ws.iter().filter_map(Value::as_str) {
            let _ = writeln!(out, "warning: {w}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_scanner_unsafe_detector_and_helpers() {
        assert!(valid_slot_name("signal_1"));
        assert!(!valid_slot_name("1bad"));
        assert!(!valid_slot_name("bad-name"));

        let src = r#"
// .factor("ignored_line_comment")
/* .factors("ignored_block_comment") */
fn run(ctx: &mut BeforeTradingContext<'_>) {
    let _ = ctx.factor("alpha", sym);
    let _ = ctx.factors("beta");
    let _ = ctx.factor("esc\"slot", sym);
    let s = "unsafe { not real }";
    let _ = s;
    let _unsafe_ident = 1;
}
export_strategy!(MyStrat,);
"#;
        let slots = scan_factor_slot_literals(src);
        assert!(slots.contains("alpha"));
        assert!(slots.contains("beta"));
        assert!(!slots.contains("ignored_line_comment"));
        assert!(!slots.contains("ignored_block_comment"));
        assert!(!contains_unsafe_code(src));
        assert!(contains_unsafe_code("fn f() { unsafe { } }"));
        assert!(!contains_unsafe_code("// unsafe {}\n/* unsafe {} */"));
        assert_eq!(
            extract_exported_strategy_type(src).as_deref(),
            Some("MyStrat")
        );
        assert_eq!(extract_exported_strategy_type("export_strategy!()"), None);
    }

    #[test]
    fn check_table_renders_metadata_params_smoke_and_warnings() {
        let out = check_table(&json!({
            "name": "demo",
            "market": "cn_a",
            "source_sha256": "abc123",
            "metadata": {"name": "Demo", "version": "1.2.0", "description": "desc"},
            "param_specs": [
                {"key": "top_k", "value_type": "usize", "default_value": "20", "range": "1..=500", "description": "k"},
                {"key": "mode", "value_type": "string", "default_value": "open", "choices": ["open", "close"], "description": "m"},
                {"key": "flag", "value_type": "bool", "default_value": "false", "description": "f"}
            ],
            "smoke": {"days": 3, "orders_submitted": 2, "logs_emitted": 1, "queried_slots": ["signal"]},
            "warnings": ["unused slot"]
        }));
        assert!(out.contains("strategy check: OK (demo, market=cn_a)"));
        assert!(out.contains("Demo v1.2.0"));
        assert!(out.contains("[1..=500]"));
        assert!(out.contains("[open|close]"));
        assert!(out.contains("smoke: 3 days, 2 orders, 1 logs"));
        assert!(out.contains("warning: unused slot"));
    }

    #[test]
    fn check_local_validates_manifest_source_and_sdk_resolution() {
        let dir =
            std::env::temp_dir().join(format!("qsuite-strat-check-unit-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let hint = dir.join("missing-sdk");

        assert!(check_local(&hint, dir.join("absent"), true).is_err());

        // Invalid TOML
        fs::write(dir.join("strategy.toml"), "[[broken").unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());

        // Rejects numeric name
        fs::write(
            dir.join("strategy.toml"),
            "name = \"12345\"\nsource = \"strategy.rs\"\n",
        )
        .unwrap();
        assert!(check_local(&hint, dir.join("strategy.toml"), true).is_err());

        // Rejects unsupported market
        fs::write(
            dir.join("strategy.toml"),
            "name = \"ok\"\nmarket = \"forex\"\nsource = \"strategy.rs\"\n",
        )
        .unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());

        // Rejects invalid factor_slots array / duplicate slot
        fs::write(
            dir.join("strategy.toml"),
            "name = \"ok\"\nfactor_slots = \"bad\"\nsource = \"strategy.rs\"\n",
        )
        .unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());
        fs::write(
            dir.join("strategy.toml"),
            "name = \"ok\"\n[[factor_slots]]\nslot = \"dup\"\n[[factor_slots]]\nslot = \"dup\"\n",
        )
        .unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());

        // Rejects missing / empty / unsafe source
        fs::write(
            dir.join("strategy.toml"),
            "name = \"ok\"\nsource = \"strategy.rs\"\n",
        )
        .unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());
        fs::write(dir.join("strategy.rs"), "   \n").unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());
        fs::write(dir.join("strategy.rs"), "fn f() { unsafe { } }").unwrap();
        assert!(check_local(&hint, dir.clone(), true).is_err());

        // Missing SDK & outdated SDK
        fs::write(dir.join("strategy.rs"), "fn f() {}").unwrap();
        assert!(resolve_local_sdk(&dir, &hint).is_err());
        let outdated = dir.join("sdk-old");
        fs::create_dir_all(&outdated).unwrap();
        fs::write(
            dir.join("Cargo.toml"),
            "[dependencies]\nqsuite-strategy-sdk = { path = \"sdk-old\" }\n",
        )
        .unwrap();
        assert_eq!(
            resolve_local_sdk(&dir, &hint).unwrap(),
            outdated.canonicalize().unwrap()
        );
        assert!(check_local(&hint, dir.clone(), true).is_err());

        // check_cache_root returns a valid path containing strategy-check
        let root = check_cache_root();
        assert!(root.to_string_lossy().contains("strategy-check"));

        let _ = fs::remove_dir_all(&dir);
    }
}
