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
    for k in ["factor_slots", "param_specs"] {
        metadata[k] = s.get(k).cloned().unwrap_or(json!([]));
    }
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
    if build.get("param_specs").is_some() && build["param_specs"] != strategy["param_specs"] {
        return Err(CliError::invalid_response(
            "compiled build param_specs do not match pushed strategy",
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
        "factor_slots": s["factor_slots"],
        "param_specs": s["param_specs"]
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
        && build["param_specs"] == detail["strategy"]["param_specs"]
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
