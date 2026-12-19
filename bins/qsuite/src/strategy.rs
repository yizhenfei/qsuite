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
                wait: _,
            } => push(c, path, compile || force_compile, force_compile),
            Self::List { status, q, limit } => c.get(&query(
                "strategies",
                json!({ "status":status,"q":q,"limit":limit}),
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
    let mut metadata = json!({"name":name,"description":s["description"].as_str().unwrap_or_default(),"source":"strategy.rs"});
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
fn push(c: &Client, path: PathBuf, compile: bool, force: bool) -> Result<Value> {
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
    let body = compact(
        json!({"name":name,"description":s["description"],"source_code":source,"factor_slots":s["factor_slots"],"param_specs":s["param_specs"]}),
    );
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
        return Ok(json!({"reused":true,"build":build,"strategy":detail}));
    }
    let result = c.post(&format!("{path}/compile"), json!({}))?;
    let strategy = &result["strategy"];
    if strategy["last_compile_status"] != "succeeded" {
        return Err(format!(
            "compile failed: {} {}",
            strategy["last_diagnostics"],
            scalar(&strategy["last_compile_output"])
        )
        .into());
    }
    let build = &result["latest_build"];
    if build["source_sha256"] != sha {
        return Err("compiled source does not match pushed strategy".into());
    }
    Ok(json!({"reused":false,"build":build,"strategy":result}))
}
