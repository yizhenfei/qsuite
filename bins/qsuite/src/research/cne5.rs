use crate::*;

#[derive(clap::Args)]
struct Diagnosis {
    #[arg(value_parser = clap::value_parser!(i64).range(1..))]
    id: i64,
    #[arg(long)]
    segment: Option<i32>,
    #[arg(long)]
    ret_kind: Option<enums::Cne5ReturnKindArg>,
}

impl Diagnosis {
    fn path(&self, c: &Client) -> Result<String> {
        Ok(format!(
            "{}/factors/{}/cne5",
            c.cfg.study_path(None)?,
            self.id
        ))
    }

    fn fields(&self) -> Value {
        compact(json!({"segment":self.segment,"ret_kind":self.ret_kind.map(|kind|kind.as_str())}))
    }

    fn read(&self, c: &Client, daily: bool) -> Result<Value> {
        let mut fields = self.fields();
        fields["daily"] = json!(daily);
        c.get(&query(&self.path(c)?, fields))
    }
}

#[derive(clap::Args)]
pub struct Submit {
    #[command(flatten)]
    diagnosis: Diagnosis,
    #[arg(long, conflicts_with = "wait")]
    no_wait: bool,
    /// Wait for completion and fetch the summary (default).
    #[arg(long)]
    wait: bool,
}

impl Submit {
    pub fn run(self, c: &Client) -> Result<Value> {
        let job = c.post(&self.diagnosis.path(c)?, self.diagnosis.fields())?;
        if self.no_wait || (job["status"] == "completed" && job["task_id"].is_null()) {
            return Ok(job);
        }
        let task_id = job["task_id"]
            .as_i64()
            .ok_or_else(|| CliError::invalid_response("missing CNE5 task_id"))?;
        c.poll_task(task_id, |client, _| self.diagnosis.read(client, false))
    }
}

#[derive(clap::Args)]
pub struct Show {
    #[command(flatten)]
    diagnosis: Diagnosis,
    #[arg(long)]
    daily: bool,
}

impl Show {
    pub fn run(self, c: &Client) -> Result<Value> {
        self.diagnosis.read(c, self.daily)
    }
}

fn parse_scope(value: &str) -> std::result::Result<String, String> {
    if value == "accepted"
        || value
            .strip_prefix("factor-set:")
            .and_then(|s| s.parse::<i64>().ok())
            .is_some_and(|id| id > 0)
    {
        Ok(value.to_owned())
    } else {
        Err("expected accepted or factor-set:<positive ID>".into())
    }
}

#[derive(clap::Args)]
pub struct Backfill {
    #[arg(long)]
    segment: i32,
    #[arg(long)]
    ret_kind: Option<enums::Cne5ReturnKindArg>,
    #[arg(long, default_value = "accepted", value_parser = parse_scope, value_name = "accepted|factor-set:<ID>")]
    scope: String,
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(i64).range(0..))]
    after: i64,
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=100))]
    limit: u32,
    #[arg(long)]
    apply: bool,
}

impl Backfill {
    pub fn run(self, c: &Client) -> Result<Value> {
        if !c.cfg.study_explicit {
            return Err(CliError::invalid_argument("cne5-backfill requires --study").into());
        }
        let path = format!("{}/factors/cne5-backfill", c.cfg.study_path(None)?);
        c.post(
            &path,
            compact(json!({
                "segment": self.segment,
                "ret_kind": self.ret_kind.map(|kind| kind.as_str()),
                "scope": self.scope,
                "after": self.after,
                "limit": self.limit,
                "apply": self.apply,
            })),
        )
    }
}
