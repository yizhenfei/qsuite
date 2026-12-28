use crate::*;
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::CheckedFactor;
use qsuite_factor_types::eval::CompressedFingerprint;
use qsuite_factor_types::eval::FactorFingerprint;
use qsuite_factor_types::{ExprMatch, FactorSourceSpec, FingerprintRecord};
use rusqlite::{Connection, Transaction};
use std::collections::{BTreeMap, BTreeSet};

type Result<T> = std::result::Result<T, FactorServiceError>;

impl FactorService {
    /// Global factor asset registry (sole writer of `factors` and `expr_candidates`).
    pub fn registry(&self) -> FactorRegistry<'_> {
        FactorRegistry(self)
    }

    /// Closed automated mining arena service.
    pub fn arenas(&self) -> MiningArenaService<'_> {
        MiningArenaService(self)
    }

    /// Objective evaluation facts and compressed fingerprint metadata archive.
    pub fn evals(&self) -> FactorEvalArchive<'_> {
        FactorEvalArchive(self)
    }

    /// Conservative pure-X directed global factor curation service.
    pub fn curation(&self) -> FactorCurationService<'_> {
        FactorCurationService(self)
    }

    /// Downstream study seeding & pure-SQLite factor source specification export port.
    pub fn sync_export(&self) -> FactorSyncPort<'_> {
        FactorSyncPort(self)
    }

    /// Downstream research study lifecycle service (distinct from the global factor library).
    pub fn studies(&self) -> StudyService<'_> {
        StudyService(self)
    }
}

/// Zero-cost facade handle for global factor registry operations.
#[derive(Debug, Clone, Copy)]
pub struct FactorRegistry<'a>(&'a FactorService);

impl FactorRegistry<'_> {
    pub fn resolve_factor_id(&self, market: MarketDomain, target: &str) -> Result<i64> {
        self.0.resolve_factor_id(market, target)
    }

    pub fn get_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        self.0.get_global_factor_detail(target)
    }

    pub fn get_factor_full_detail(&self, target: &str) -> Result<FactorFullDetail> {
        self.0.get_global_factor_full_detail(target)
    }

    pub fn list_factors(&self, query: &ListFactorsQuery) -> Result<FactorPage> {
        self.0.list_global_factors_page(query)
    }

    pub fn list_factors_by_ids(
        &self,
        market: MarketDomain,
        ids: &[i64],
        max_discovery_end: Option<TradeDate>,
    ) -> Result<Vec<FactorRecord>> {
        self.0.list_factors_by_ids(market, ids, max_discovery_end)
    }

    pub fn list_factors_by_ids_in(
        db: &Connection,
        market: MarketDomain,
        ids: &[i64],
        max_discovery_end: Option<TradeDate>,
    ) -> Result<Vec<FactorRecord>> {
        FactorService::list_factors_by_ids_in(db, market, ids, max_discovery_end)
    }

    pub fn check_expr_presence(
        &self,
        market: MarketDomain,
        checked: &CheckedFactor,
    ) -> Result<Option<ExprMatch>> {
        self.0.check_expr_presence(market, checked)
    }

    pub fn stored_equivalent_expr(&self, checked: &CheckedFactor) -> Result<Option<CheckedFactor>> {
        self.0.stored_equivalent_expr(checked)
    }

    pub fn check_expr_presence_in(
        db: &Connection,
        market: MarketDomain,
        checked: &CheckedFactor,
    ) -> Result<Option<ExprMatch>> {
        FactorService::check_expr_presence_in(db, market, checked)
    }

    pub fn create_factor(&self, cmd: CreateFactorCmd<'_>) -> Result<CreateFactorOutcome> {
        self.0.create_factor(cmd)
    }

    pub fn create_factor_in(
        tx: &Transaction<'_>,
        cmd: CreateFactorCmd<'_>,
    ) -> Result<CreateFactorOutcome> {
        FactorService::create_factor_in(tx, cmd)
    }

    pub fn update_factor_meta(&self, id: i64, patch: FactorMetaPatch<'_>) -> Result<FactorRecord> {
        self.0.update_factor_meta(id, patch)
    }

    pub fn update_factor_meta_in(
        tx: &Transaction<'_>,
        id: i64,
        patch: FactorMetaPatch<'_>,
    ) -> Result<FactorRecord> {
        FactorService::update_factor_meta_in(tx, id, patch)
    }

    pub fn save_expr_candidate(&self, cmd: SaveExprCandidateCmd<'_>) -> Result<i64> {
        self.0.save_expr_candidate(cmd)
    }

    pub fn save_expr_candidate_in(
        tx: &Transaction<'_>,
        cmd: SaveExprCandidateCmd<'_>,
    ) -> Result<i64> {
        FactorService::save_expr_candidate_in(tx, cmd)
    }

    pub fn list_unpromoted_candidates(
        &self,
        market: MarketDomain,
        max_generated_end: Option<TradeDate>,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ExprCandidateRecord>> {
        self.0
            .list_unpromoted_candidates(market, max_generated_end, cursor, limit)
    }
}

/// Zero-cost facade handle for closed automated mining arena operations.
#[derive(Debug, Clone, Copy)]
pub struct MiningArenaService<'a>(&'a FactorService);

impl MiningArenaService<'_> {
    pub fn create(&self, input: CreateMiningArenaInput<'_>) -> Result<MiningArenaRecord> {
        self.0.create_mining_arena(input)
    }

    pub fn create_in(
        tx: &Transaction<'_>,
        input: CreateMiningArenaInput<'_>,
    ) -> Result<MiningArenaRecord> {
        FactorService::create_mining_arena_in(tx, input)
    }

    pub fn resolve_in(tx: &Connection, target: &str) -> Result<MiningArenaRecord> {
        FactorService::resolve_mining_arena_in(tx, target)
    }

    pub fn get(&self, target: &str) -> Result<MiningArenaDetail> {
        self.0.get_mining_arena(target)
    }

    pub fn list(&self, query: &ListMiningArenasQuery) -> Result<MiningArenaPage> {
        self.0.list_mining_arenas(query)
    }

    pub fn update(
        &self,
        target: &str,
        input: UpdateMiningArenaInput<'_>,
    ) -> Result<MiningArenaDetail> {
        self.0.update_mining_arena(target, input)
    }

    pub fn update_in(
        tx: &Transaction<'_>,
        target: &str,
        input: UpdateMiningArenaInput<'_>,
    ) -> Result<(i64, Vec<i64>)> {
        FactorService::update_mining_arena_in(tx, target, input)
    }

    pub fn check_candidates(
        &self,
        arena_id: i64,
        candidates: &[&CheckedFactor],
        ignore_sign: bool,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        self.0.check_candidates(arena_id, candidates, ignore_sign)
    }

    pub fn check_candidates_in(
        db: &Connection,
        arena_id: i64,
        candidates: &[&CheckedFactor],
        ignore_sign: bool,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        FactorService::check_candidates_in(db, arena_id, candidates, ignore_sign)
    }

    pub fn list_factors(
        &self,
        target: &str,
        query: &ListMiningArenaFactorsQuery,
    ) -> Result<MiningArenaFactorPage> {
        self.0.list_mining_arena_factors(target, query)
    }

    pub fn get_factor(&self, arena_id: i64, target: &str) -> Result<FactorRecord> {
        self.0.get_factor_in_arena(arena_id, target)
    }

    pub fn get_factor_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
    ) -> Result<FactorRecord> {
        FactorService::get_factor_in_arena_in(tx, arena_id, target)
    }

    pub fn list_accepted_fingerprints(
        &self,
        arena_id: i64,
        fp_config_hash: &str,
        dimensions: (usize, usize),
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        self.0.list_accepted_fingerprint_meta_page_in_arena(
            arena_id,
            fp_config_hash,
            dimensions,
            after_id,
            limit,
        )
    }

    pub fn list_factor_hashes(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ArenaFactorHash>> {
        self.0.list_arena_factor_hashes(arena_id, cursor, limit)
    }

    pub fn list_rejection_hashes(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ArenaRejectionHash>> {
        self.0.list_arena_rejection_hashes(arena_id, cursor, limit)
    }

    pub fn save_mined_factor(&self, cmd: SaveMinedFactorCmd<'_>) -> Result<SaveMinedFactorOutcome> {
        self.0.save_mined_factor(cmd)
    }

    pub fn save_mined_factor_in(
        tx: &Transaction<'_>,
        cmd: SaveMinedFactorCmd<'_>,
    ) -> Result<SaveMinedFactorOutcome> {
        FactorService::save_mined_factor_in(tx, cmd)
    }

    pub fn save_rejected_candidate(&self, cmd: SaveArenaRejectionCmd<'_>) -> Result<i64> {
        self.0.save_rejected_candidate(cmd)
    }

    pub fn save_rejected_candidate_in(
        tx: &Transaction<'_>,
        cmd: SaveArenaRejectionCmd<'_>,
    ) -> Result<i64> {
        FactorService::save_rejected_candidate_in(tx, cmd)
    }

    pub fn list_rejections(
        &self,
        arena_target: &str,
        query: &ArenaRejectionQuery,
    ) -> Result<ArenaRejectionPage> {
        self.0.list_arena_rejections(arena_target, query)
    }

    pub fn preview_import(
        &self,
        arena_target: &str,
        opts: &ArenaImportOptions,
        resolved_eval_config_hash: Option<&str>,
    ) -> Result<ArenaImportDryRunPreview> {
        self.0
            .preview_arena_import(arena_target, opts, resolved_eval_config_hash)
    }

    pub fn create_import_run(
        &self,
        arena_target: &str,
        opts: &ArenaImportOptions,
        submitted_by: Option<&str>,
    ) -> Result<ArenaImportRunRecord> {
        self.0
            .create_arena_import_run_with_submitter(arena_target, opts, submitted_by)
    }

    pub fn list_import_runs(
        &self,
        arena_target: &str,
        limit: usize,
        offset: usize,
    ) -> Result<ArenaImportRunPage> {
        self.0.list_arena_import_runs(arena_target, limit, offset)
    }

    pub fn get_import_detail(
        &self,
        arena_target: &str,
        run_id: i64,
        outcome: Option<ArenaImportOutcome>,
        items_limit: usize,
        items_offset: usize,
    ) -> Result<ArenaImportDetail> {
        self.0
            .get_arena_import_detail(arena_target, run_id, outcome, items_limit, items_offset)
    }

    pub fn update_factor_status(
        &self,
        arena_target: &str,
        factor_target: &str,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
    ) -> Result<()> {
        self.0
            .update_mining_arena_factor_status(arena_target, factor_target, status, status_note)
    }

    pub fn update_factor_status_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        factor_id: i64,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
        name: Option<&str>,
    ) -> Result<FactorRecord> {
        FactorService::update_mining_arena_factor_status_in(
            tx,
            arena_id,
            factor_id,
            status,
            status_note,
            name,
        )
    }

    pub fn finalize_factor_status_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        factor_id: i64,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
        proposed_name: Option<&str>,
    ) -> Result<FactorRecord> {
        FactorService::finalize_mining_arena_factor_status_in(
            tx,
            arena_id,
            factor_id,
            status,
            status_note,
            proposed_name,
        )
    }

    pub fn accepted_generation(&self, arena_id: i64) -> Result<i64> {
        self.0.arena_accepted_generation(arena_id)
    }

    pub fn accepted_generation_in(tx: &Connection, arena_id: i64) -> Result<i64> {
        FactorService::arena_accepted_generation_in(tx, arena_id)
    }

    pub fn is_factor_accepted_in(tx: &Connection, arena_id: i64, factor_id: i64) -> Result<bool> {
        FactorService::is_factor_accepted_in_arena(tx, arena_id, factor_id)
    }
}

/// Zero-cost facade handle for objective evaluation facts and compressed fingerprint metadata.
#[derive(Debug, Clone, Copy)]
pub struct FactorEvalArchive<'a>(&'a FactorService);

impl FactorEvalArchive<'_> {
    pub fn list_fingerprints(
        &self,
        fp_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<Vec<FingerprintRecord>> {
        self.0.list_fingerprints(fp_config_hash, factor_ids)
    }

    pub fn prepare_verified_zlib_blob(
        &self,
        compressed: &[u8],
        expected_sha256: &str,
    ) -> Result<String> {
        self.0
            .prepare_verified_zlib_blob(compressed, expected_sha256)
    }

    pub fn upsert_compressed_fingerprints(
        &self,
        batch: &[(i64, &CompressedFingerprint)],
    ) -> Result<()> {
        self.0.upsert_compressed_fingerprints(batch)
    }

    pub fn write_compressed_fingerprints_in(
        tx: &Connection,
        batch: &[(i64, &CompressedFingerprint, &str)],
    ) -> Result<()> {
        FactorService::write_compressed_fingerprints_in(tx, batch)
    }

    pub fn upsert_fingerprints(&self, batch: &[(i64, &FactorFingerprint)]) -> Result<()> {
        self.0.upsert_fingerprints(batch)
    }

    pub fn write_prepared_raw_fingerprints_in(
        tx: &Connection,
        batch: &[PreparedRawFingerprint<'_>],
    ) -> Result<()> {
        FactorService::write_raw_fingerprints_in(tx, batch)
    }

    pub fn get_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        self.0.get_global_factor_detail(target)
    }

    pub fn get_factor_full_detail(&self, target: &str) -> Result<FactorFullDetail> {
        self.0.get_global_factor_full_detail(target)
    }

    pub fn active_blob_hashes(&self) -> Result<BTreeSet<String>> {
        self.0.active_blob_hashes()
    }

    pub fn active_fingerprint_blob_hashes(&self) -> Result<BTreeSet<String>> {
        self.0.active_fingerprint_blob_hashes()
    }
}

/// Zero-cost facade handle for conservative pure-X directed global curation operations.
#[derive(Debug, Clone, Copy)]
pub struct FactorCurationService<'a>(&'a FactorService);

impl FactorCurationService<'_> {
    pub fn stats(&self) -> Result<CurationStats> {
        self.0.curation_stats()
    }

    pub fn stats_for_market(&self, market: Option<MarketDomain>) -> Result<CurationStats> {
        self.0.curation_stats_for_market(market)
    }

    pub fn get_run(&self, id: i64) -> Result<CurationRunRecord> {
        self.0.get_curation_run(id)
    }

    pub fn list_runs(&self, limit: usize) -> Result<Vec<CurationRunRecord>> {
        self.0.list_curation_runs(limit)
    }

    pub fn get_factor_curation(&self, target: &str) -> Result<Option<FactorCurationRecord>> {
        self.0.get_factor_curation(target)
    }

    pub fn get_factor_curation_detail(&self, target: &str) -> Result<FactorCurationDetail> {
        self.0.get_factor_curation_detail(target)
    }

    pub fn set_override(
        &self,
        target: &str,
        value: Option<CurationOverride>,
    ) -> Result<FactorCurationRecord> {
        self.0.set_curation_override(target, value)
    }

    pub fn start_run(&self, mode: CurationRunMode) -> Result<CurationRunRecord> {
        self.0.start_curation_run(mode)
    }

    pub fn start_owned_run(
        &self,
        market: MarketDomain,
        mode: CurationRunMode,
        seed: Option<&SeedExecution<'_>>,
    ) -> Result<CurationRunRecord> {
        self.0.start_owned_curation(market, mode, seed)
    }

    pub fn start_run_for_task_in(
        tx: &Transaction<'_>,
        curation_task_id: i64,
        market: MarketDomain,
        mode: CurationRunMode,
    ) -> Result<CurationRunRecord> {
        FactorService::start_curation_run_for_task_in(tx, curation_task_id, market, mode)
    }

    pub fn reset_for_full_rebuild(&self) -> Result<()> {
        self.0.reset_curation_for_full_rebuild()
    }

    pub fn reset_in(tx: &Transaction<'_>, market: Option<MarketDomain>) -> Result<()> {
        FactorService::reset_curation_in(tx, market)
    }

    pub fn fail_run(&self, run_id: i64, err: &str) -> Result<()> {
        self.0.fail_curation_run(run_id, err)
    }

    pub fn fail_run_in(conn: &Connection, run_id: i64, err: &str) -> Result<()> {
        FactorService::fail_curation_run_in(conn, run_id, err)
    }

    pub fn fail_running_runs_in(conn: &Connection, err: &str) -> Result<usize> {
        FactorService::fail_running_curation_runs_in(conn, err)
    }

    pub fn recover_stale_runs(&self) -> Result<usize> {
        self.0.recover_stale_curation_runs()
    }

    pub fn research_session(&self, read_only: bool) -> Result<ResearchSession> {
        self.0.research_session(read_only)
    }
}

/// Zero-cost facade handle for downstream factor source specs and study seeding.
#[derive(Debug, Clone, Copy)]
pub struct FactorSyncPort<'a>(&'a FactorService);

impl FactorSyncPort<'_> {
    pub fn get_factor_source_spec(&self, factor_id: i64) -> Result<FactorSourceSpec> {
        self.0.get_factor_source_spec(factor_id)
    }

    pub fn get_factor_source_spec_for_study_segment(
        &self,
        factor_id: i64,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<FactorSourceSpec> {
        self.0
            .get_factor_source_spec_for_study_segment(factor_id, study_id, segment_seq)
    }

    pub fn list_factor_source_specs(
        &self,
        factor_ids: &[i64],
    ) -> Result<BTreeMap<i64, FactorSourceSpec>> {
        self.0.list_factor_source_specs(factor_ids)
    }

    pub fn list_factor_source_specs_for_study_segment(
        &self,
        factor_ids: &[i64],
        study_id: i64,
        segment_seq: i32,
    ) -> Result<BTreeMap<i64, FactorSourceSpec>> {
        self.0
            .list_factor_source_specs_for_study_segment(factor_ids, study_id, segment_seq)
    }

    pub fn estimate_study_seed_candidates(&self, study_id: i64) -> Result<usize> {
        self.0.estimate_study_seed_candidates(study_id)
    }

    pub fn create_study_seed_run(
        &self,
        study_target: Option<&str>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedRunRecord> {
        self.0.create_study_seed_run(study_target, opts)
    }

    pub fn get_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        self.0.get_study_seed_run(run_id)
    }

    pub fn list_study_seed_runs(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<StudySeedRunRecord>> {
        self.0.list_study_seed_runs(study_id, limit)
    }
}

/// Zero-cost facade handle for downstream research study lifecycle operations.
#[derive(Debug, Clone, Copy)]
pub struct StudyService<'a>(&'a FactorService);

impl StudyService<'_> {
    pub fn resolve(&self, target: Option<&str>) -> Result<StudyRecord> {
        self.0.resolve_study(target)
    }

    pub fn resolve_for_market(
        &self,
        target: Option<&str>,
        market: Option<&str>,
    ) -> Result<StudyRecord> {
        self.0.resolve_study_for_market(target, market)
    }

    pub fn get_detail(&self, target: &str) -> Result<StudyDetail> {
        self.0.get_study_detail(target)
    }

    pub fn list(&self, q: &ListStudiesQuery) -> Result<StudyPage> {
        self.0.list_studies(q)
    }

    pub fn list_page(&self, q: &ListStudiesQuery) -> Result<StudyPage> {
        self.0.list_studies_page(q)
    }

    pub fn list_templates(&self) -> Result<Vec<StudyTemplateRecord>> {
        self.0.list_study_templates()
    }

    pub fn create(&self, input: CreateStudyInput<'_>) -> Result<StudyRecord> {
        self.0.create_study(input)
    }

    pub fn update(&self, target: &str, input: UpdateStudyInput<'_>) -> Result<StudyRecord> {
        self.0.update_study(target, input)
    }

    pub fn advance(&self, target: &str) -> Result<StudyRecord> {
        self.0.advance_study(target)
    }

    pub fn set_default(&self, target: &str) -> Result<StudyRecord> {
        self.0.set_default_study(target)
    }

    pub fn attach_factor(
        &self,
        study_id: i64,
        factor_id: i64,
        origin: StudyFactorOrigin,
    ) -> Result<FactorRecord> {
        self.0.attach_factor_to_study(study_id, factor_id, origin)
    }

    pub fn attach_factor_in(
        tx: &Transaction<'_>,
        study_id: i64,
        factor_id: i64,
        origin: StudyFactorOrigin,
    ) -> Result<FactorRecord> {
        FactorService::attach_factor_to_study_in(tx, study_id, factor_id, origin)
    }

    pub fn list_factors(&self, query: &ListFactorsQuery) -> Result<Vec<FactorListItem>> {
        self.0.list_factors(query)
    }

    pub fn list_factors_page(&self, query: &ListFactorsQuery) -> Result<FactorPage> {
        self.0.list_factors_page(query)
    }

    pub fn get_factor_detail(&self, study_id: Option<i64>, target: &str) -> Result<FactorDetail> {
        self.0.get_factor_detail_in_study(study_id, target)
    }
}
