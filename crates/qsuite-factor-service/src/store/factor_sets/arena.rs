//! Manual intake from mining arenas. Neither entry point reuses an arena evaluation
//! as study evidence. Snapshot members need no study association until publication.
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ArenaAttachRequest {
    pub source_arena_ids: Vec<i64>,
    pub exclude_sources: Vec<FactorSource>,
    pub exclude_field_groups: Vec<FieldGroup>,
    pub max_discovery_end_date: Option<TradeDate>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ArenaSnapshotRequest {
    pub name: Option<String>,
    pub set_id: Option<i64>,
    // Only omission on re-import means "reuse the saved options".
    #[serde(deserialize_with = "source_ids", skip_serializing_if = "Vec::is_empty")]
    pub source_arena_ids: Vec<i64>,
    pub exclude_sources: Vec<FactorSource>,
    pub exclude_field_groups: Vec<FieldGroup>,
    pub max_discovery_end_date: Option<TradeDate>,
    pub dry_run: bool,
    pub preview_token: Option<String>,
    pub rebuild_set_ids: Vec<i64>,
}

fn source_ids<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Vec<i64>, D::Error> {
    let ids = Vec::<i64>::deserialize(d)?;
    if ids.is_empty() {
        return Err(serde::de::Error::custom(
            "source_arena_ids must not be empty",
        ));
    }
    Ok(ids)
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ArenaSkipGroup {
    pub count: usize,
    pub ids: Vec<i64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArenaAttachReport {
    pub dry_run: bool,
    pub watermark_cutoff: Option<String>,
    pub total_candidates: usize,
    pub would_attach_ids: Vec<i64>,
    pub attached_ids: Vec<i64>,
    pub skipped: BTreeMap<String, ArenaSkipGroup>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArenaSnapshotReport {
    pub dry_run: bool,
    pub set_id: Option<i64>,
    /// Current version on preview (zero for a new set), committed version on apply.
    pub version: i64,
    pub preview_token: String,
    pub source_arena_ids: Vec<i64>,
    pub watermark_cutoff: Option<String>,
    pub total_candidates: usize,
    pub factor_count: usize,
    pub changed: bool,
    pub added_ids: Vec<i64>,
    pub removed_ids: Vec<i64>,
    pub unchanged_ids: Vec<i64>,
    pub updated_ids: Vec<i64>,
    pub skipped: BTreeMap<String, ArenaSkipGroup>,
    pub rolling_set_ids: Vec<i64>,
    pub rebuilds: Vec<StudyFactorSetDetail>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntakeOptions {
    source_arena_ids: Vec<i64>,
    exclude_sources: Vec<FactorSource>,
    exclude_field_groups: Vec<FieldGroup>,
    max_discovery_end_date: Option<TradeDate>,
}

impl IntakeOptions {
    fn normalize(&mut self, db: &Connection, study: &StudyRecord) -> Result<Option<String>> {
        self.source_arena_ids.sort_unstable();
        self.source_arena_ids.dedup();
        self.exclude_sources.sort_by_key(ToString::to_string);
        self.exclude_sources.dedup();
        self.exclude_field_groups.sort_unstable();
        self.exclude_field_groups.dedup();
        if self.source_arena_ids.is_empty() || self.source_arena_ids[0] <= 0 {
            return Err(InvalidInput(
                "source_arena_ids requires one or more positive IDs".into(),
            ));
        }
        let mut stmt = db.prepare_cached("SELECT market FROM mining_arenas WHERE id=?")?;
        for &id in &self.source_arena_ids {
            let market = stmt
                .query_row([id], |r| r.get::<_, String>(0))
                .optional()?
                .ok_or_else(|| {
                    InvalidInput(format!("source_arena_ids: arena #{id} does not exist"))
                })?;
            if market != study.market {
                return Err(InvalidInput(format!(
                    "source_arena_ids: arena #{id} market {market} differs from study market {}",
                    study.market
                )));
            }
        }
        // Both manual intake operations enforce the unlocked boundary even in a
        // study that otherwise ignores the discovery watermark.
        let end = study
            .current_segment()
            .and_then(|seg| seg.end_date.as_deref())
            .map(|raw| study::segment_end_trade_date(&study.market, raw))
            .transpose()?;
        if let (Some(max), Some(end)) = (self.max_discovery_end_date, end)
            && max > end
        {
            return Err(InvalidInput(format!(
                "max_discovery_end_date {max} exceeds segment end {end}"
            )));
        }
        study::require_active_study(study)?;
        study::require_phase(study, PhaseKind::FactorScreening)?;
        Ok(self.max_discovery_end_date.or(end).map(|d| d.to_string()))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Intake {
    Snapshot,
    Attach,
}

struct Selection {
    cutoff: Option<String>,
    total: usize,
    members: Vec<ArenaSnapshotMember>,
    skipped: BTreeMap<String, ArenaSkipGroup>,
}

fn select(
    db: &Connection,
    study: &StudyRecord,
    options: &mut IntakeOptions,
    mode: Intake,
) -> Result<Selection> {
    let cutoff = options.normalize(db, study)?;
    let mut skipped = BTreeMap::new();
    for reason in ["excluded", "missing_watermark", "after_cutoff"]
        .into_iter()
        .chain(
            match mode {
                Intake::Snapshot => &["draft", "rejected", "curation"][..],
                Intake::Attach => &["already_attached"][..],
            }
            .iter()
            .copied(),
        )
    {
        skipped.insert(reason.to_owned(), ArenaSkipGroup::default());
    }
    let mut members = Vec::new();
    let mut stmt = db.prepare(
        "WITH accepted AS (
           SELECT DISTINCT af.factor_id FROM json_each(?1) i
           JOIN mining_arena_factors af ON af.arena_id=i.value AND af.status='accepted'
         )
         SELECT f.id, f.expr_hash, f.discovery_end_date, f.source, f.field_groups_json, sf.status,
                ((c.factor_id IS NULL OR c.asset_scope IN ('universal', ?4))
                 AND COALESCE(c.manual_override, '') != 'force_skip'
                 AND (c.factor_id IS NULL OR c.manual_override='force_keep' OR c.verdict='keep')) IS TRUE
         FROM accepted a JOIN factors f ON f.id=a.factor_id
         LEFT JOIN study_factors sf ON sf.study_id=?2 AND sf.factor_id=f.id
         LEFT JOIN factor_curations c ON c.factor_id=f.id
         WHERE f.market=?3 AND (f.kind='expr' OR
             (?5 AND f.kind='gru' AND EXISTS (SELECT 1 FROM factor_gru_specs g
                 WHERE g.factor_id=f.id AND g.factor_set_id IS NULL)))
         ORDER BY f.id"
    )?;
    let mut rows = stmt.query(params![
        serde_json::to_string(&options.source_arena_ids)?,
        study.id,
        study.market,
        scope(study),
        mode == Intake::Attach,
    ])?;
    let mut total = 0;
    while let Some(r) = rows.next()? {
        total += 1;
        let id = r.get(0)?;
        let status: Option<String> = r.get(5)?;
        let date: Option<String> = r.get(2)?;
        let reason = match (mode, status.as_deref()) {
            (Intake::Attach, Some(_)) => "already_attached",
            (Intake::Snapshot, Some("draft")) => "draft",
            (Intake::Snapshot, Some("rejected")) => "rejected",
            (Intake::Snapshot, _) if !r.get::<_, bool>(6)? => "curation",
            _ if options.exclude_sources.contains(&parse_stored(r.get(3)?)?)
                || (!options.exclude_field_groups.is_empty()
                    && parse_field_groups_json(r.get(4)?)?
                        .iter()
                        .any(|g| options.exclude_field_groups.contains(g))) =>
            {
                "excluded"
            }
            _ => {
                if let Some(discovery_end_date) = date {
                    if cutoff.as_ref().is_none_or(|end| &discovery_end_date <= end) {
                        members.push(ArenaSnapshotMember {
                            factor_id: id,
                            discovery_end_date,
                            expr_hash: r.get(1)?,
                        });
                        continue;
                    }
                    "after_cutoff"
                } else {
                    "missing_watermark"
                }
            }
        };
        let group = skipped.entry(reason.to_owned()).or_default();
        group.ids.push(id);
        group.count += 1;
    }
    Ok(Selection {
        cutoff,
        total,
        members,
        skipped,
    })
}

impl FactorService {
    fn arena_intake<T>(
        &self,
        dry_run: bool,
        run: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        if dry_run {
            let mut reader = self.initialized_reader()?;
            let tx = reader.transaction()?;
            run(&tx)
        } else {
            self.write_tx(run)
        }
    }

    pub fn attach_from_arenas(
        &self,
        target: &str,
        input: &ArenaAttachRequest,
    ) -> Result<ArenaAttachReport> {
        self.arena_intake(input.dry_run, |tx| {
            let study = resolve(tx, Some(target))?;
            let mut options = IntakeOptions {
                source_arena_ids: input.source_arena_ids.clone(),
                exclude_sources: input.exclude_sources.clone(),
                exclude_field_groups: input.exclude_field_groups.clone(),
                max_discovery_end_date: input.max_discovery_end_date,
            };
            let selected = select(tx, &study, &mut options, Intake::Attach)?;
            let mut ids: Vec<_> = selected.members.into_iter().map(|m| m.factor_id).collect();
            let mut attached_ids = Vec::new();
            if !input.dry_run {
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     SELECT ?1, value, 'draft', 'manual', ?2, ?2 FROM json_each(?3)",
                    params![study.id, now(), serde_json::to_string(&ids)?],
                )?;
                attached_ids = std::mem::take(&mut ids);
            }
            Ok(ArenaAttachReport {
                dry_run: input.dry_run,
                watermark_cutoff: selected.cutoff,
                total_candidates: selected.total,
                would_attach_ids: ids,
                attached_ids,
                skipped: selected.skipped,
            })
        })
    }

    pub fn import_arena_snapshot(
        &self,
        target: &str,
        input: &ArenaSnapshotRequest,
    ) -> Result<ArenaSnapshotReport> {
        self.import_arena_snapshot_with_submitter(target, input, None)
    }

    pub fn import_arena_snapshot_with_submitter(
        &self,
        target: &str,
        input: &ArenaSnapshotRequest,
        submitted_by: Option<&str>,
    ) -> Result<ArenaSnapshotReport> {
        self.arena_intake(input.dry_run, |tx| {
            let study = resolve(tx, Some(target))?;
            import_in(tx, &study, input, submitted_by)
        })
    }
}

#[derive(Default)]
struct Previous {
    version: i64,
    options: Option<IntakeOptions>,
    members: Vec<ArenaSnapshotMember>,
    rolling_set_ids: Vec<i64>,
}

fn previous(db: &Connection, study: &StudyRecord, set_id: i64) -> Result<Previous> {
    validate_link(db, study.id, Some(set_id))?;
    let (version, raw) = db
        .query_row(
            "SELECT version, options_json FROM study_factor_set_arena_versions
         WHERE set_id=? ORDER BY version DESC LIMIT 1",
            [set_id],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
        .ok_or_else(|| InvalidInput(format!("set_id #{set_id} is not an arena snapshot")))?;
    let rolling_set_ids = db
        .prepare(
            "SELECT id FROM study_factor_sets WHERE study_id=?1 AND parent_set_id=?2
         AND json_type(spec_json, '$.rolling')='object' ORDER BY id",
        )?
        .query_map(params![study.id, set_id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Previous {
        version,
        options: Some(serde_json::from_str(&raw)?),
        members: snapshot_members(db, set_id, version)?,
        rolling_set_ids,
    })
}

fn import_in(
    tx: &Transaction<'_>,
    study: &StudyRecord,
    input: &ArenaSnapshotRequest,
    submitted_by: Option<&str>,
) -> Result<ArenaSnapshotReport> {
    if input.dry_run && input.preview_token.is_some() {
        return Err(InvalidInput("dry_run cannot include preview_token".into()));
    }
    let (name, prior) = match (input.name.as_deref(), input.set_id) {
        (Some(name), None) => {
            if !input.rebuild_set_ids.is_empty() {
                return Err(InvalidInput("rebuild_set_ids requires set_id".into()));
            }
            (
                Some(check_name(tx, study.id, name, 0)?),
                Previous::default(),
            )
        }
        (None, Some(id)) if id > 0 => (None, previous(tx, study, id)?),
        _ => {
            return Err(InvalidInput(
                "provide exactly one of name or a positive set_id".into(),
            ));
        }
    };
    let mut options = if input.source_arena_ids.is_empty() {
        if !input.exclude_sources.is_empty()
            || !input.exclude_field_groups.is_empty()
            || input.max_discovery_end_date.is_some()
        {
            return Err(InvalidInput("new filters require source_arena_ids".into()));
        }
        prior
            .options
            .clone()
            .ok_or_else(|| InvalidInput("source_arena_ids is required".into()))?
    } else {
        IntakeOptions {
            source_arena_ids: input.source_arena_ids.clone(),
            exclude_sources: input.exclude_sources.clone(),
            exclude_field_groups: input.exclude_field_groups.clone(),
            max_discovery_end_date: input.max_discovery_end_date,
        }
    };
    let selected = select(tx, study, &mut options, Intake::Snapshot)?;
    let preview_token = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(
            study.id,
            study.current_segment_seq,
            input.set_id,
            &name,
            prior.version,
            &options,
            &selected.cutoff,
            &selected.members,
            &selected.skipped,
            &prior.rolling_set_ids,
        ))?)
    );
    if !input.dry_run {
        if input.set_id.is_some() && input.preview_token.is_none() {
            return Err(InvalidInput(
                "reimport requires preview_token from dry_run".into(),
            ));
        }
        if input
            .preview_token
            .as_ref()
            .is_some_and(|token| token != &preview_token)
        {
            return Err(Conflict(
                "snapshot or selection changed; repeat dry_run for a new preview_token".into(),
            ));
        }
        if selected.members.is_empty() {
            return Err(InvalidInput(
                "no eligible arena members; the snapshot was not changed".into(),
            ));
        }
    }
    let mut seen = BTreeSet::new();
    for id in &input.rebuild_set_ids {
        if !seen.insert(*id) || prior.rolling_set_ids.binary_search(id).is_err() {
            return Err(InvalidInput(format!(
                "rebuild_set_ids requires distinct referencing rolling sets, got #{id}"
            )));
        }
    }
    let changed = prior.options.as_ref() != Some(&options) || prior.members != selected.members;
    let mut set_id = input.set_id;
    let mut version = prior.version;
    let mut rebuilds = Vec::new();
    if changed {
        let next = prior.version + 1;
        if !input.dry_run {
            let stamp = now();
            let count = selected.members.len();
            let id = match set_id {
                Some(id) => {
                    tx.execute(
                        "UPDATE study_factor_sets SET factor_count=?,updated_at=? WHERE id=?",
                        params![count, stamp, id],
                    )?;
                    id
                }
                None => {
                    tx.execute(
                        "INSERT INTO study_factor_sets(
                        study_id,name,source_kind,spec_json,factor_count,created_at,updated_at
                    ) VALUES(?1,?2,'manual','{}',?3,?4,?4)",
                        params![study.id, name, count, stamp],
                    )?;
                    tx.last_insert_rowid()
                }
            };
            tx.execute(
                "INSERT INTO study_factor_set_arena_versions(
                    set_id,version,segment_seq,options_json,created_at
                ) VALUES(?,?,?,?,?)",
                params![
                    id,
                    next,
                    study.current_segment_seq,
                    serde_json::to_string(&options)?,
                    stamp
                ],
            )?;
            let mut stmt = tx.prepare_cached(
                "INSERT INTO study_factor_set_arena_members(
                    set_id,version,factor_id,discovery_end_date,expr_hash
                 ) VALUES(?,?,?,?,?)",
            )?;
            for member in &selected.members {
                stmt.execute(params![
                    id,
                    next,
                    member.factor_id,
                    member.discovery_end_date,
                    member.expr_hash
                ])?;
            }
            version = next;
            set_id = Some(id);
        }
        if let Some(id) = input.set_id
            && !input.rebuild_set_ids.is_empty()
        {
            rebuilds = rebuild_snapshot_children_in(
                tx,
                study,
                id,
                next,
                &input.rebuild_set_ids,
                submitted_by,
                input.dry_run.then_some(selected.members.as_slice()),
            )?;
        }
    }
    let mut old: BTreeMap<_, _> = prior.members.iter().map(|m| (m.factor_id, m)).collect();
    let mut added_ids = Vec::new();
    let mut updated_ids = Vec::new();
    let mut unchanged_ids = Vec::new();
    for member in &selected.members {
        match old.remove(&member.factor_id) {
            None => added_ids.push(member.factor_id),
            Some(prev) if prev != member => updated_ids.push(member.factor_id),
            Some(_) => unchanged_ids.push(member.factor_id),
        }
    }
    Ok(ArenaSnapshotReport {
        dry_run: input.dry_run,
        set_id,
        version,
        preview_token,
        source_arena_ids: options.source_arena_ids,
        watermark_cutoff: selected.cutoff,
        total_candidates: selected.total,
        factor_count: selected.members.len(),
        changed,
        added_ids,
        updated_ids,
        removed_ids: old.into_keys().collect(),
        unchanged_ids,
        skipped: selected.skipped,
        rolling_set_ids: prior.rolling_set_ids,
        rebuilds,
    })
}
