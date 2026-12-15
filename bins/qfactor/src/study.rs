use super::{Failure, report};
use clap::{Args, Subcommand};
use qsuite_core::SecurityId;
use qsuite_factor_store::*;
use qsuite_research::FactorResearchExt;
use report::Align::{Left, Right};
use rusqlite::{Connection, OpenFlags};
use std::io::{BufRead, BufReader, Read, Write};

#[derive(Subcommand)]
pub(super) enum Command {
    Templates {
        #[arg(long)]
        json: bool,
    },
    Create(Create),
    Seed(SeedArgs),
    List {
        #[arg(long)]
        status: Option<StudyStatus>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long)]
        query: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    Show {
        study: Option<String>,
        #[arg(long)]
        json: bool,
    },
    Use {
        study: String,
        #[arg(long)]
        json: bool,
    },
    Advance {
        study: Option<String>,
        #[arg(long)]
        yes: bool,
        #[arg(long)]
        json: bool,
    },
    Complete {
        study: Option<String>,
        #[arg(long)]
        json: bool,
    },
    Void {
        study: String,
        #[arg(long)]
        json: bool,
    },
}
#[derive(Args)]
pub(super) struct SeedArgs {
    study: Option<String>,
    #[arg(long, allow_negative_numbers = true)]
    min_autocorr: Option<f64>,
    #[arg(long, default_value_t = 0.70)]
    max_corr: f64,
    #[arg(long, default_value_t = 1.0, allow_negative_numbers = true)]
    min_fitness: f64,
    #[arg(long, default_value_t = 0.02)]
    min_rank_ic: f64,
    #[arg(long)]
    no_auto_flip: bool,
    #[arg(long)]
    no_curate: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
pub(super) struct Create {
    name: String,
    #[arg(long)]
    template: Option<String>,
    #[arg(long, default_value = "")]
    desc: String,
    #[arg(long, default_value = "all-stock")]
    universe: String,
    #[arg(long)]
    benchmark: Option<String>,
    #[arg(long,default_value_t=super::DEFAULT_MIN_LIST_DAYS)]
    min_list_days: i32,
    #[arg(long)]
    neutralize: Option<String>,
    #[arg(long,default_value="open",value_parser=["open","vwap"])]
    exec_price: String,
    #[arg(long, required = true, value_name = "[NAME=]START..[END]")]
    segment: Vec<String>,
    #[arg(long,value_name="PHASE=SEQ",value_parser=binding)]
    bind: Vec<StudyPhaseBinding>,
    #[arg(long)]
    set_default: bool,
    #[arg(long)]
    json: bool,
}
fn binding(raw: &str) -> Result<StudyPhaseBinding, String> {
    let (kind, seq) = super::parameter(raw)?;
    Ok(StudyPhaseBinding {
        phase_kind: kind.parse().map_err(|_| format!("invalid phase {kind}"))?,
        segment_seq: seq.parse().map_err(|_| format!("invalid segment {seq}"))?,
    })
}
impl Create {
    fn save(&self, store: &FactorStore) -> Result<StudyRecord, Failure> {
        let template = if let Some(key) = &self.template {
            let t = store
                .list_study_templates()?
                .into_iter()
                .find(|t| t.key == *key)
                .ok_or_else(|| Failure(1, format!("unknown template {key}")))?;
            if t.segments.len() != self.segment.len() {
                return Err(Failure(
                    1,
                    format!("template {key} requires {} segments", t.segments.len()),
                ));
            }
            Some(t)
        } else {
            None
        };
        let phases = if self.bind.is_empty() {
            &template
                .as_ref()
                .ok_or_else(|| Failure(1, "--template or --bind is required".into()))?
                .phases
        } else {
            &self.bind
        };
        let segments = self
            .segment
            .iter()
            .enumerate()
            .map(|(i, raw)| {
                let (name, dates) = match raw.split_once('=') {
                    Some((name, dates)) => (name.to_owned(), dates),
                    None => (
                        template.as_ref().map_or_else(
                            || format!("Segment {}", i + 1),
                            |t| t.segments[i].name.clone(),
                        ),
                        raw.as_str(),
                    ),
                };
                let (start, end) = dates.split_once("..").ok_or_else(|| {
                    Failure(
                        1,
                        format!("invalid segment {raw:?}, expected [NAME=]START..[END]"),
                    )
                })?;
                Ok(StudySegmentInput {
                    name,
                    start_date: start.into(),
                    end_date: (!end.is_empty()).then(|| end.into()),
                })
            })
            .collect::<Result<Vec<_>, Failure>>()?;
        let universe = self.universe.trim();
        let benchmark = self.benchmark.as_deref().unwrap_or_else(|| {
            if universe.parse::<SecurityId>().is_ok() {
                universe
            } else {
                super::DEFAULT_UNIVERSE
            }
        });
        let neutralize = self
            .neutralize
            .as_deref()
            .unwrap_or(if universe == "all-etf" {
                "none"
            } else {
                "sector"
            });
        Ok(store.create_study(CreateStudyInput {
            name: &self.name,
            description: &self.desc,
            universe,
            benchmark,
            min_list_days: self.min_list_days,
            neutralize,
            exec_price: &self.exec_price,
            segments: &segments,
            phases,
            set_default: self.set_default,
        })?)
    }
}

impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        FactorStoreError::from(e).into()
    }
}

fn has_study_jobs(db: &Connection) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name='study_id')",
        [],
        |row| row.get(0),
    )
}
fn detail(store: &FactorStore, id: i64) -> Result<StudyDetail, Failure> {
    let mut d = store.get_study_detail(&id.to_string())?;
    let db = Connection::open_with_flags(store.path(), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if has_study_jobs(&db)? {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM jobs WHERE study_id=?1 AND status IN ('queued','running')",
            [id],
            |r| r.get(0),
        )?;
        if count > 0 {
            d.advance_warnings.push(AdvanceWarning {
                code: "active_jobs".into(),
                message: format!("{count} queued or running jobs will be stopped"),
            });
        }
    }
    Ok(d)
}

fn advance(
    store: &FactorStore,
    d: StudyDetail,
    yes: bool,
    stdin: &mut dyn Read,
    tty: bool,
    err: &mut dyn Write,
) -> Result<StudyRecord, Failure> {
    if !yes && !d.advance_warnings.is_empty() {
        let warnings = d
            .advance_warnings
            .iter()
            .map(|w| format!("{}: {}", w.code, w.message))
            .collect::<Vec<_>>()
            .join(", ");
        if !tty {
            return Err(Failure(
                1,
                format!("advance warnings present ({warnings}); pass --yes to confirm"),
            ));
        }
        write!(err, "{warnings}\nAdvance study? [y/N] ")?;
        err.flush()?;
        let mut answer = String::new();
        BufReader::new(stdin).read_line(&mut answer)?;
        if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            return Err(Failure(1, "advance cancelled".into()));
        }
    }
    let db = Connection::open_with_flags(store.path(), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let has_jobs = has_study_jobs(&db)?;
    let saved = store.advance_study(&d.study.id.to_string())?;
    if has_jobs {
        db.execute("UPDATE jobs SET status=CASE WHEN status='queued' THEN 'cancelled' ELSE status END, stop_reason=COALESCE(stop_reason,'study_advanced') WHERE study_id=?1 AND status IN ('queued','running')",[saved.id]).map_err(|e|Failure(3,format!("study advanced but failed to stop jobs: {e}")))?;
    }
    Ok(saved)
}

pub(super) fn execute(
    cmd: Command,
    target: Option<&str>,
    store: &FactorStore,
    (market, compute_threads): (impl FnOnce() -> qsuite_store::DataStore, Option<usize>),
    (stdin, tty): (&mut dyn Read, bool),
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let resolve = |s: Option<String>| store.resolve_study(s.as_deref().or(target));
    let update = |s: &str, status| {
        store.update_study(
            s,
            UpdateStudyInput {
                status: Some(status),
                ..Default::default()
            },
        )
    };
    let (s, json) = match cmd {
        Command::Seed(args) => {
            let options = StudySeedOptions {
                min_autocorr: args.min_autocorr,
                max_abs_rank_corr: args.max_corr,
                min_fitness: args.min_fitness,
                min_rank_ic_mean: args.min_rank_ic,
                auto_curate: !args.no_curate,
                auto_flip_sign: !args.no_auto_flip,
                compute_threads,
                ..Default::default()
            };
            let mut data = qsuite_data_engine::DataEngine::new(market());
            let result =
                store.seed_study(args.study.as_deref().or(target), &mut data, None, &options)?;
            if args.json {
                report::json(out, &result)?;
            } else {
                writeln!(
                    out,
                    "Study {} (segment {})  eligible {}  signal passed {}  quality passed {}  correlated {}  accepted {}",
                    result.study_name,
                    result.segment_seq,
                    result.candidates_eligible,
                    result.signal_passed,
                    result.quality_passed,
                    result.corr_rejected,
                    result.accepted_count
                )?;
            }
            return Ok(());
        }
        Command::Templates { json } => {
            let templates = store.list_study_templates()?;
            if json {
                return Ok(report::json(out, &templates)?);
            }
            let rows = templates
                .into_iter()
                .map(|t| vec![t.key, t.name, t.segments.len().to_string(), t.description])
                .collect::<Vec<_>>();
            return Ok(report::write_table(
                out,
                &[
                    ("Key", Left),
                    ("Name", Left),
                    ("Segments", Right),
                    ("Description", Left),
                ],
                &rows,
            )?);
        }
        Command::List {
            status,
            universe,
            query,
            limit,
            json,
        } => {
            let page = store.list_studies_page(&ListStudiesQuery {
                status,
                universe,
                query,
                limit,
                offset: 0,
            })?;
            if json {
                return Ok(report::json(out, &page)?);
            }
            let rows = page
                .items
                .into_iter()
                .map(|item| {
                    let s = item.study;
                    vec![
                        s.id.to_string(),
                        s.name,
                        s.status.to_string(),
                        s.is_default.to_string(),
                        s.universe,
                        s.current_segment_seq.to_string(),
                        item.total_factor_count.to_string(),
                    ]
                })
                .collect::<Vec<_>>();
            return Ok(report::write_table(
                out,
                &[
                    ("ID", Right),
                    ("Name", Left),
                    ("Status", Left),
                    ("Default", Left),
                    ("Universe", Left),
                    ("Segment", Right),
                    ("Factors", Right),
                ],
                &rows,
            )?);
        }
        Command::Show { study, json } => {
            let d = detail(store, resolve(study)?.id)?;
            if json {
                return Ok(report::json(out, &d)?);
            }
            summary(out, &d.study)?;
            writeln!(
                out,
                "{}\nUniverse {} | benchmark {} | min list days {} | neutralize {} | exec price {}",
                d.study.description,
                d.study.universe,
                d.study.benchmark,
                d.study.min_list_days,
                d.study.neutralize,
                d.study.exec_price
            )?;
            let rows = d
                .study
                .segments
                .iter()
                .map(|seg| {
                    vec![
                        seg.seq.to_string(),
                        seg.name.clone(),
                        seg.start_date.clone(),
                        seg.end_date.clone().unwrap_or_default(),
                        (seg.seq <= d.study.current_segment_seq).to_string(),
                        d.study
                            .phases
                            .iter()
                            .filter(|p| p.segment_seq == seg.seq)
                            .map(|p| p.phase_kind.to_string())
                            .collect::<Vec<_>>()
                            .join(", "),
                    ]
                })
                .collect::<Vec<_>>();
            report::write_table(
                out,
                &[
                    ("Seq", Right),
                    ("Name", Left),
                    ("Start", Left),
                    ("End", Left),
                    ("Unlocked", Left),
                    ("Phases", Left),
                ],
                &rows,
            )?;
            writeln!(
                out,
                "Factors {} | accepted formulas {}",
                d.total_factor_count, d.accepted_expr_count
            )?;
            for w in d.advance_warnings {
                writeln!(out, "{}: {}", w.code, w.message)?
            }
            return Ok(());
        }
        Command::Create(args) => (args.save(store)?, args.json),
        Command::Use { study, json } => (store.set_default_study(&study)?, json),
        Command::Advance { study, yes, json } => (
            advance(
                store,
                detail(store, resolve(study)?.id)?,
                yes,
                stdin,
                tty,
                err,
            )?,
            json,
        ),
        Command::Complete { study, json } => (
            update(&resolve(study)?.id.to_string(), StudyStatus::Completed)?,
            json,
        ),
        Command::Void { study, json } => (update(&study, StudyStatus::Voided)?, json),
    };
    if json {
        report::json(out, &s)?
    } else {
        summary(out, &s)?
    }
    Ok(())
}
fn summary(out: &mut dyn Write, s: &StudyRecord) -> std::io::Result<()> {
    writeln!(
        out,
        "#{} {} | {} | current segment {}/{} | default {}",
        s.id,
        s.name,
        s.status,
        s.current_segment_seq,
        s.segments.len(),
        s.is_default
    )
}
