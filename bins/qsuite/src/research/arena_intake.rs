use super::*;

#[derive(clap::Args)]
#[group(id = "arena_selection", multiple = true)]
pub struct ArenaSelection {
    /// Source arena ID. Repeat to take the union of accepted factors.
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    from_arena: Option<Vec<i64>>,
    /// Comma-separated factor sources to exclude.
    #[arg(long, value_delimiter = ',', requires = "from_arena")]
    exclude_sources: Option<Vec<enums::FactorSourceArg>>,
    /// Comma-separated field groups to exclude.
    #[arg(long, value_delimiter = ',', requires = "from_arena")]
    exclude_field_groups: Option<Vec<enums::FieldGroupArg>>,
    /// Inclusive discovery date cap (YYYY-MM-DD).
    #[arg(long, requires = "from_arena")]
    max_discovery_end_date: Option<String>,
}

impl ArenaSelection {
    pub(super) fn body(self, dry_run: bool) -> Value {
        compact(json!({
            "source_arena_ids": self.from_arena,
            "exclude_sources": self.exclude_sources.map(|xs| xs.into_iter().map(|s| s.as_str()).collect::<Vec<_>>()),
            "exclude_field_groups": self.exclude_field_groups.map(|xs| xs.into_iter().map(|g| g.as_str()).collect::<Vec<_>>()),
            "max_discovery_end_date": self.max_discovery_end_date,
            "dry_run": dry_run,
        }))
    }
}

#[derive(clap::Args)]
pub struct ImportSnapshot {
    /// Name for a new fixed factor set.
    #[arg(
        long,
        required_unless_present = "set_id",
        conflicts_with = "set_id",
        requires = "from_arena"
    )]
    name: Option<String>,
    /// Replace the snapshot, including removals. Omit --from-arena to reuse its saved selection.
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    set_id: Option<i64>,
    #[command(flatten)]
    selection: ArenaSelection,
    /// Show membership changes, referencing rolling sets and a preview token.
    #[arg(long, conflicts_with = "preview_token")]
    dry_run: bool,
    /// Token returned by --dry-run. Required when replacing a snapshot.
    #[arg(long)]
    preview_token: Option<String>,
    /// Copy this rolling set's rules to a new build against the replacement. Repeatable.
    #[arg(long, requires = "set_id", conflicts_with = "name", value_parser = clap::value_parser!(i64).range(1..))]
    rebuild_set: Option<Vec<i64>>,
    /// Return the report and rebuild task IDs immediately.
    #[arg(long, conflicts_with = "wait")]
    no_wait: bool,
    /// Wait for requested rebuilds (default).
    #[arg(long)]
    wait: bool,
}

impl ImportSnapshot {
    pub(super) fn run(self, client: &Client, path: &str) -> Result<Value> {
        if self.set_id.is_some() && !self.dry_run && self.preview_token.is_none() {
            return Err(CliError::invalid_argument(
                "reimport requires --preview-token from a prior --dry-run",
            )
            .into());
        }
        let mut body = self.selection.body(self.dry_run);
        body["name"] = json!(self.name);
        body["set_id"] = json!(self.set_id);
        body["preview_token"] = json!(self.preview_token);
        body["rebuild_set_ids"] = json!(self.rebuild_set);
        let mut report = client.post(&format!("{path}/import"), compact(body))?;
        if !self.no_wait
            && !self.dry_run
            && let Some(rebuilds) = report.get_mut("rebuilds").and_then(Value::as_array_mut)
        {
            for detail in rebuilds {
                let set_id = id(detail, "id")?;
                let task = detail["build_task_id"].as_i64().ok_or_else(|| {
                    CliError::invalid_response(format!(
                        "missing build_task_id for rebuilt set #{set_id}"
                    ))
                })?;
                *detail = client.poll_task(task, |c, _| c.get(&format!("{path}/{set_id}")))?;
            }
        }
        Ok(report)
    }
}
