"""Offline mutation tests for the source and manifest guards."""

import runpy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

guards = runpy.run_path(str(Path(__file__).with_name("check-invariants.py")))


class InvariantTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        scope = guards["task_literals"].__globals__
        self.enterContext(patch.dict(scope, ROOT=self.root))
        self.write("Cargo.toml", '[workspace.lints.rust]\nunsafe_code="forbid"')

    def write(self, path, value):
        dest = self.root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(value, encoding="utf-8")

    def test_lint_attributes_and_cargo_tables(self):
        root = "crates/qsuite-pricing"
        self.write(
            root + "/src/lib.rs",
            "#![expect(unsafe_code)]\n#[cfg_attr(test, allow(clippy::float_cmp))]",
        )
        self.write(
            root + "/Cargo.toml",
            '[lints.clippy]\nfloat-arithmetic={level="warn", priority=1}',
        )
        self.write("bins/foo/Cargo.toml", '[lints.rust]\nunsafe_code="allow"')
        scan = guards["lint_overrides"]
        self.assertEqual(
            scan(("bins", "crates"), "rust", "unsafe_code"),
            {root + "/src/lib.rs", "bins/foo/Cargo.toml"},
        )
        self.assertEqual(
            scan(guards["FIXED_POINT_DIRS"], "clippy", r"float_\w+"),
            {root + "/src/lib.rs", root + "/Cargo.toml"},
        )
        self.write("Cargo.toml", '[workspace.lints.rust.unsafe_code]\nlevel="warn"')
        self.assertEqual(scan((), "rust", "unsafe_code"), {"Cargo.toml"})

    def test_sdk_conversion_does_not_exempt_other_arithmetic(self):
        path = "crates/qsuite-strategy-sdk/src/types.rs"
        self.write(
            path,
            """
#[expect(clippy::float_arithmetic, reason = "analysis")]
pub fn to_f64(self) -> f64 { self.raw as f64 / 100.0 }
#[allow(clippy::float_cmp)]
fn compare() {}
""",
        )
        self.assertEqual(
            guards["lint_overrides"](
                guards["FIXED_POINT_DIRS"], "clippy", r"float_\w+"
            ),
            {path, path + ":to_f64"},
        )

    def test_sdk_stats_exempts_only_declared_risk_statistics(self):
        path = "crates/qsuite-strategy-sdk/src/stats.rs"
        allowed = '#![allow(clippy::float_arithmetic, reason = "Dimensionless returns and risk statistics only")]'
        scan = guards["lint_overrides"]
        self.write(path, allowed)
        self.assertEqual(
            scan(guards["FIXED_POINT_DIRS"], "clippy", r"float_\w+"), {path + ":stats"}
        )
        self.write(path, allowed + "\n" + allowed)
        self.assertEqual(
            scan(guards["FIXED_POINT_DIRS"], "clippy", r"float_\w+"),
            {path + ":stats", path},
        )
        self.write(path, allowed.replace("arithmetic", "cmp"))
        self.assertEqual(
            scan(guards["FIXED_POINT_DIRS"], "clippy", r"float_\w+"), {path}
        )

    def test_service_cannot_open_private_connections(self):
        self.write("bins/qsuited/src/live.rs", "Store::open_cli_readonly(path)")
        self.write(
            guards["MONITOR"],
            """
fn serve() { Connection::open(path) }
#[cfg(test)]
mod tests {
    fn setup() { Connection::open_in_memory() }
}
fn extra() { rusqlite::Connection::open_with_flags(path, flags) }
""",
        )
        errors = guards["check_shared_pool"]()
        self.assertEqual(sum("from_pool" in err for err in errors), 3)

    def test_wire_blobs_require_skip_on_the_exact_field(self):
        sample = """
#[derive(Serialize)]
struct Payload {
    pub key: [u8; 32],
    #[serde(skip)]
    pub safe: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leak: Option<Vec<u8>>,
    pub more: Vec<Vec<u8>>,
}
"""
        scan = guards["unskipped_blobs"]
        self.assertEqual(scan(sample, False), {"Payload.leak", "Payload.more"})
        self.assertEqual(scan("struct Wire { bytes: Vec<u8> }", True), {"Wire.bytes"})
        self.assertEqual(guards["check_binary_attachments"](), [])

    def test_protocol_rejects_untagged_payloads_and_preserves_only_registered_exception(
        self,
    ):
        path = "crates/qsuite-worker-proto/src/fixture/protocol.rs"
        gru = "crates/qsuite-factor-types/src/gru.rs"
        prefix = "#[derive(Serialize, Deserialize)]\n"
        self.write(
            gru,
            prefix
            + "struct GruModelEntry { #[serde(skip)] pub safetensors_bytes: Vec<u8> }",
        )
        scan = guards["check_binary_attachments"]
        for declaration, names in (
            ("struct Data { #[serde(skip)] pub bytes: Vec<u8> }", set()),
            ("struct Data { pub bytes: Vec<u8> }", {"Data.bytes"}),
            ("struct Data(pub Vec<u8>);", {"Data.0"}),
            ("enum Data { Archive(Vec<u8>) }", {"Data.Archive.0"}),
            (
                "struct Data { pub parts: std::collections::BTreeMap<String, Vec<u8>> }",
                {"Data.parts"},
            ),
        ):
            with self.subTest(declaration=declaration):
                self.write(path, prefix + declaration)
                errors = scan()
                self.assertEqual(len(errors), len(names), errors)
                for name in names:
                    self.assertTrue(
                        any(f"{path}:{name}" in entry for entry in errors), errors
                    )
        self.write(path, prefix + "struct Data(#[serde(skip)] pub Vec<u8>);")
        self.write(
            gru,
            prefix + "struct GruModelEntry { pub safetensors_bytes: Vec<u8> }",
        )
        self.assertEqual(len(scan()), 1)
        self.assertIn("GruModelEntry.safetensors_bytes", scan()[0])

    def test_skip_applies_to_only_the_annotated_field_or_variant(self):
        sample = """
#[derive(serde::Serialize)]
pub enum Frame<T>
where
    T: Clone,
{
    // Misleading syntax {(
    #[doc = r#"A comma, unmatched )]"#]
    Empty,
    #[serde(skip)]
    Ignored(Vec<u8>),
    Tuple(#[serde(skip)] Vec<u8>, Option<(T, Vec<u8>)>),
    Named {
        #[serde(default, skip)]
        safe: BTreeMap<String, Vec<u8>>,
        #[serde(rename = "skip")]
        parts: BTreeMap<String, Option<Vec<u8>>>,
        label: String,
    },
    Last(Vec<u8>),
}
#[derive(Deserialize)]
struct Pair<T>(pub(crate) T, #[serde(skip)] pub Vec<u8>, pub Vec<u8>);
"""
        self.assertEqual(
            guards["unskipped_blobs"](sample, False),
            {
                "Frame.Tuple.1",
                "Frame.Named.parts",
                "Frame.Last.0",
                "Pair.2",
            },
        )

    def test_unmapped_task_literals_and_stale_labels_fail(self):
        self.write(
            "crates/qsuite-jobs/src/manager/background.rs",
            """
task.stage = "new_stage".into();
ctx.set_wait_reason(Some("new_wait"))?;
let sql = "WHERE status IN ('queued','running')";
""",
        )
        self.write(
            "crates/qsuite-factor-service/src/types.rs",
            'controlled_enum!(StudySeedRunPhase, "snake_case", Phase => "new_phase");',
        )
        self.write(
            "crates/qsuite-jobs/src/task_runtime.sql",
            "UPDATE tasks SET stage='sql_stage';\nUPDATE tasks SET wait_reason='memory' WHERE wait_reason='memory_pressure';",
        )
        self.write("web/src/components/ConsoleUI.tsx", "  provider: '等待模型服务',")
        stages, waits = guards["task_literals"]()
        self.assertEqual(stages, {"new_stage", "new_phase", "sql_stage"})
        self.assertEqual(waits, {"new_wait", "memory"})
        errors = "\n".join(guards["check_task_vocab"]())
        for value in stages | waits:
            self.assertIn(value, errors)
        self.assertNotIn("provider", errors)

    def test_provider_wait_is_canonical(self):
        wave = (
            Path(__file__).resolve().parents[1]
            / "crates/qsuite-jobs/src/manager/wave.rs"
        )
        source = wave.read_text(encoding="utf-8")
        # Both clients enter the typed quota wait before acquiring a permit,
        # and switch to the response wait only after acquisition.
        self.assertEqual(source.count(".with_request_guard(request_guard)"), 2)
        quota = source.index("wait.set(Some(WaitReason::Provider), None)")
        permit = source.index("p = acquire", quota)
        response = source.index("wait.set(Some(WaitReason::ProviderResponse), journal)")
        self.assertLess(permit, response)
        self.assertIn("impl Drop for ModelWait", source)

    def test_type_aliases_expand_without_false_positives(self):
        sample = """
pub type Payload = Vec<u8>;
pub type Parts = std::collections::BTreeMap<String, Vec<u8>>;
type Raw = Vec<u8>;
type Alias = Raw;
type Wrapped = Option<Alias>;
pub type Unused = Vec<u8>;
type CycleA = CycleB;
type CycleB = CycleA;
type SelfLoop = Option<Box<SelfLoop>>;
type T = Vec<u8>;
type Generic<U> = Vec<U>;

trait HasPayload {
    type Assoc = Vec<u8>;
}
impl HasPayload for Safe {
    type ImplOnly = Vec<u8>;
}
mod inner {
    pub type ModOnly = Vec<u8>;
}

#[derive(Serialize, Deserialize)]
struct Direct {
    #[serde(skip)]
    pub skipped: Payload,
    pub raw: Payload,
    pub parts: Parts,
    pub wrapped: Wrapped,
}

#[derive(Serialize)]
struct TupleAlias(pub Payload);

#[derive(Serialize)]
enum EnumAlias {
    Archive(Payload),
    #[serde(skip)]
    Skipped(Payload),
}

#[derive(Serialize)]
struct Safe<T> {
    pub shadowed: T,
    pub qualified: other::Payload,
    pub crate_path: crate::Payload,
    pub prefixed: MyPayload,
    pub nested: Payload::Inner,
    pub generic: Generic<u8>,
    pub cycle: CycleA,
    pub loop_ref: SelfLoop,
    pub assoc: Assoc,
    pub impl_only: ImplOnly,
    pub mod_only: ModOnly,
}
"""
        self.assertEqual(
            guards["unskipped_blobs"](sample, False),
            {
                "Direct.raw",
                "Direct.parts",
                "Direct.wrapped",
                "TupleAlias.0",
                "EnumAlias.Archive.0",
            },
        )

    def test_dockerfile_worker_isolation_guard(self):
        self.write(
            "Dockerfile",
            "FROM debian:bookworm-slim AS runtime-base\n"
            "RUN apt-get install -y libgomp1\n"
            "FROM runtime-base AS worker-runtime\n"
            "COPY --from=rust-builder /out/qworker /usr/local/bin/qworker\n",
        )
        self.assertEqual(guards["check_dockerfile_worker_isolation"](), [])

        self.write(
            "Dockerfile",
            "FROM debian:bookworm-slim AS runtime-base\n"
            "RUN apt-get install -y python3\n"
            "FROM runtime-base AS worker-runtime\n"
            "COPY /out/qsuited /usr/local/bin/qsuited\n",
        )
        errs = guards["check_dockerfile_worker_isolation"]()
        self.assertTrue(any("python3" in e or "Python interpreter" in e for e in errs))
        self.assertTrue(any("qsuited" in e for e in errs))

        scope = guards["check_dockerfile_worker_isolation"].__globals__
        with patch.dict(
            scope,
            DOCKERFILE_WORKER_ISOLATION_EXCEPTIONS={"worker-runtime:nonexistent": "stale"},
        ):
            stale = guards["check_dockerfile_worker_isolation"]()
            self.assertTrue(any("stale exception" in e for e in stale))

    def test_write_tx_io_boundary_guard(self):
        self.write(
            "crates/qsuite-jobs/src/clean.rs",
            "fn ok(pool: &Pool) { pool.write_tx(|tx| { tx.execute(\"SELECT 1\", []) }); }\n"
            "#[cfg(test)]\n"
            "mod tests { fn t(pool: &Pool) { pool.write_tx(|_| { put_blob(p, b); }); } }\n",
        )
        self.assertEqual(guards["check_write_tx_io_boundary"](), [])

        self.write(
            "crates/qsuite-jobs/src/bad.rs",
            "fn bad(pool: &Pool) {\n"
            "    pool.write_tx(|tx| {\n"
            "        let _ = put_blob(dir, bytes);\n"
            "        let _ = ureq::get(\"https://example.com\");\n"
            "        Ok(())\n"
            "    });\n"
            "}\n",
        )
        errs = guards["check_write_tx_io_boundary"]()
        self.assertTrue(any("put_blob" in e for e in errs))
        self.assertTrue(any("ureq::" in e for e in errs))

        scope = guards["check_write_tx_io_boundary"].__globals__
        with patch.dict(
            scope,
            WRITE_TX_IO_EXCEPTIONS={"crates/qsuite-jobs/src/gone.rs:put_blob": "stale"},
        ):
            stale = guards["check_write_tx_io_boundary"]()
            self.assertTrue(any("stale exception" in e for e in stale))

    def test_web_api_contract_guard(self):
        self.write(
            "crates/qsuite-storage/src/tasks/types.rs",
            "pub enum TaskKind { Mining, FactorEval }\n"
            "pub enum TaskStatus { Queued, Running }\n",
        )
        self.write(
            "bins/qsuited/src/http/auth_routes.rs",
            "pub(super) async fn auth_me() {\n"
            "    json!({\"enabled\": false, \"authenticated\": true});\n"
            "    json!({\"enabled\": true, \"authenticated\": false});\n"
            "}\n",
        )
        self.write(
            "web/src/api/types.ts",
            "export type AuthState = {\n"
            "  enabled: boolean;\n"
            "  authenticated: boolean;\n"
            "};\n"
            "export type TaskKind = 'mining' | 'factor_eval';\n"
            "export type TaskStatus = 'queued' | 'running';\n",
        )
        self.assertEqual(guards["check_web_api_contract"](), [])

        self.write(
            "web/src/api/types.ts",
            "export interface Dup { a: number; }\n"
            "export interface Dup { b: string; }\n"
            "export type AuthState = { enabled: boolean; };\n"
            "export type TaskKind = 'mining';\n"
            "export type TaskStatus = 'queued' | 'running' | 'extra';\n",
        )
        errs = guards["check_web_api_contract"]()
        self.assertTrue(any("duplicate exported" in e and "Dup" in e for e in errs))
        self.assertTrue(any("TaskKind mismatch" in e and "factor_eval" in e for e in errs))
        self.assertTrue(any("TaskStatus mismatch" in e and "extra" in e for e in errs))
        self.assertTrue(any("AuthState mismatch" in e and "authenticated" in e for e in errs))

    def test_ignored_test_allowlist_guard(self):
        self.write(
            "crates/foo/tests/a.rs",
            "#[test]\n#[ignore = \"live\"]\nfn ok_live() { run(); }\n"
            "#[test]\n#[ignore]\nfn sneaked() { run(); }\n",
        )
        scope = guards["check_ignored_tests"].__globals__
        with patch.dict(
            scope,
            IGNORED_TEST_ALLOWLIST={
                "crates/foo/tests/a.rs::ok_live": "allowed",
                "crates/foo/tests/gone.rs::old": "stale",
            },
            clear=False,
        ):
            errs = guards["check_ignored_tests"]()
        self.assertTrue(any("unapproved exception" in e and "sneaked" in e for e in errs))
        self.assertTrue(any("stale exception" in e and "gone.rs::old" in e for e in errs))
        self.assertFalse(any("ok_live" in e for e in errs))

    def test_lint_suppressions_guard(self):
        self.write(
            "crates/foo/src/lib.rs",
            "#[allow(warnings)]\nfn a() {}\n"
            "#[allow(dead_code)]\nfn b() {}\n"
            "#[cfg(test)]\nmod tests { #[allow(dead_code)] fn helper() {} }\n",
        )
        self.write(
            "crates/foo/tests/it.rs",
            "#[allow(clippy::all)]\n#[test]\nfn t() { assert_eq!(1, 2); }\n",
        )
        scope = guards["check_lint_suppressions"].__globals__
        with patch.dict(
            scope,
            PROD_UNUSED_ALLOW_RATCHET={"crates/foo/src/old.rs:dead_code": "stale"},
            clear=False,
        ):
            errs = guards["check_lint_suppressions"]()
        self.assertTrue(any("crates/foo/src/lib.rs:warnings" in e for e in errs))
        self.assertTrue(any("crates/foo/tests/it.rs:clippy::all" in e for e in errs))
        self.assertTrue(any("crates/foo/src/lib.rs:dead_code" in e for e in errs))
        self.assertTrue(any("stale exception" in e and "old.rs:dead_code" in e for e in errs))

    def test_empty_test_bodies_guard(self):
        self.write(
            "crates/foo/tests/empty.rs",
            "#[test]\nfn empty_fn() {}\n"
            "#[tokio::test]\nasync fn trivial_fn() { assert!(true); }\n"
            "#[test]\nfn real_fn() { assert_eq!(compute(), 42); }\n",
        )
        self.write(
            "scripts/test_sample.py",
            "def test_pass():\n    \"\"\"doc\"\"\"\n    pass\n"
            "def test_true():\n    assert True\n"
            "def test_real():\n    assert 1 + 1 == 2\n",
        )
        errs = guards["check_empty_test_bodies"]()
        self.assertTrue(any("empty_fn" in e for e in errs))
        self.assertTrue(any("trivial_fn" in e for e in errs))
        self.assertTrue(any("test_pass" in e for e in errs))
        self.assertTrue(any("test_true" in e for e in errs))
        self.assertFalse(any("real_fn" in e for e in errs))
        self.assertFalse(any("test_real" in e for e in errs))

    def test_coverage_exclusions_guard(self):
        self.write("crates/foo/src/clean.rs", "pub fn ok() -> i32 { 1 }\n")
        self.assertEqual(guards["check_coverage_exclusions"](), [])

        self.write(
            "crates/foo/src/bad.rs",
            "#[coverage(off)]\npub fn a() {}\n"
            "#[cfg_attr(coverage_nightly, coverage(off))]\npub fn b() {}\n"
            "// LCOV_EXCL_LINE\n"
            "// LCOV_EXCL_START\n"
            "// grcov-excl-line\n",
        )
        errs = guards["check_coverage_exclusions"]()
        self.assertTrue(any("crates/foo/src/bad.rs:coverage(off)" in e for e in errs))
        self.assertTrue(any("LCOV_EXCL_LINE" in e for e in errs))
        self.assertTrue(any("LCOV_EXCL_START" in e for e in errs))
        self.assertTrue(any("grcov-excl-line" in e for e in errs))

    def test_assertionless_rust_tests_guard(self):
        self.write(
            "crates/foo/tests/asserts.rs",
            "#[test]\nfn only_discard() { let _ = compute(); }\n"
            "#[tokio::test]\nasync fn only_unwrap() { fetch().await.unwrap(); }\n"
            "#[test]\nfn with_eq() { assert_eq!(compute(), 42); }\n"
            "#[test]\nfn with_raw_byte_str() {\n"
            '    let s = br#"{"a": 1}"#;\n'
            "    assert_eq!(s.len(), 8);\n"
            "}\n"
            "#[test]\n#[should_panic]\nfn panics_ok() { boom(); }\n"
            "#[test]\nfn helper_ok() { verify_invariants(); }\n",
        )
        scope = guards["check_assertionless_rust_tests"].__globals__
        with patch.dict(scope, ASSERTIONLESS_TEST_RATCHET={}, clear=False):
            errs = guards["check_assertionless_rust_tests"]()
        self.assertTrue(any("only_discard" in e for e in errs))
        self.assertTrue(any("only_unwrap" in e for e in errs))
        self.assertFalse(any("with_eq" in e for e in errs))
        self.assertFalse(any("with_raw_byte_str" in e for e in errs))
        self.assertFalse(any("panics_ok" in e for e in errs))
        self.assertFalse(any("helper_ok" in e for e in errs))

    def test_direct_sqlite_dep_ban_blocks_prod_and_allows_dev_deps(self):
        self.write(
            "crates/qsuite-research/Cargo.toml",
            '[package]\nname = "qsuite-research"\n[dependencies]\nserde = "1"\n[dev-dependencies]\nrusqlite = "0.32"\n',
        )
        self.assertEqual(
            guards["check_forbidden_direct_deps"](
                "qsuite-research", guards["SQLITE_FORBIDDEN_DEPS"], {}
            ),
            [],
        )
        self.write(
            "crates/qsuite-research/Cargo.toml",
            '[package]\nname = "qsuite-research"\n[dependencies]\nrusqlite = "0.32"\n',
        )
        errs = guards["check_forbidden_direct_deps"](
            "qsuite-research", guards["SQLITE_FORBIDDEN_DEPS"], {}
        )
        self.assertEqual(len(errs), 1)
        self.assertIn("rusqlite", errs[0])

    def test_sql_table_write_owners_guard(self):
        # Authorized sole owners, migrations, comments, prose strings, and #[cfg(test)] are allowed.
        self.write(
            "crates/qsuite-factor-service/src/store/register.rs",
            'fn ok() { "INSERT INTO factors(name) VALUES(?1)"; "INSERT INTO expr_candidates(expr_hash) VALUES(?1)"; }\n',
        )
        self.write(
            "crates/qsuite-factor-service/src/store/mining_arenas.rs",
            'fn ok() { "INSERT INTO mining_arena_rejections(arena_id) VALUES(?1)"; }\n',
        )
        self.write(
            "crates/qsuite-factor-service/src/store/migrate_v31.rs",
            'fn m() { "INSERT INTO factors(name) VALUES(?1)"; }\n',
        )
        self.write(
            "crates/qsuite-factor-service/src/store/upgrade_v21.rs",
            'fn u() { "INSERT INTO factors(name) VALUES(?1)"; }\n',
        )
        self.write(
            "crates/qsuite-jobs/src/clean.rs",
            '// INSERT INTO factors(name) VALUES(1)\n'
            'fn msg() -> &\'static str { "cannot update factors now" }\n'
            '#[cfg(test)]\nmod tests {\n'
            '    fn seed() { let _ = "INSERT INTO factors(name) VALUES(1)"; }\n'
            '}\n',
        )
        self.assertEqual(guards["check_sql_table_write_owners"](), [])

        # Unauthorized writers must fail.
        self.write(
            "crates/qsuite-factor-service/src/store/other.rs",
            'fn bad() { let _ = "INSERT INTO factors(name) VALUES(?1)"; let _ = "INSERT INTO expr_candidates(x) VALUES(?1)"; let _ = "INSERT INTO mining_arena_rejections(x) VALUES(?1)"; }\n',
        )
        self.write(
            "crates/qsuite-jobs/src/foo.rs",
            'fn bad() { let _ = "UPDATE factors SET name=?1"; let _ = "DELETE FROM mining_arenas WHERE id=?1"; }\n',
        )
        self.write(
            "bins/qsuited/src/bar.rs",
            'fn bad() { let _ = "INSERT INTO backtest_runs(id) VALUES(?1)"; }\n',
        )
        errs = guards["check_sql_table_write_owners"]()
        self.assertTrue(any("other.rs" in e and "'factors'" in e for e in errs))
        self.assertTrue(any("other.rs" in e and "'expr_candidates'" in e for e in errs))
        self.assertTrue(any("other.rs" in e and "'mining_arena_rejections'" in e for e in errs))
        self.assertTrue(any("foo.rs" in e and "UPDATE 'factors'" in e for e in errs))
        self.assertTrue(any("foo.rs" in e and "DELETE FROM 'mining_arenas'" in e for e in errs))
        self.assertTrue(any("bar.rs" in e and "'backtest_runs'" in e for e in errs))

    def test_factor_ast_lexical_scan_guard(self):
        self.write(
            "crates/qsuite-factor/src/spec.rs",
            "fn ok() { let _ = (ExprKind::Ident, BuiltinField::from_ident); }\n",
        )
        self.write(
            "crates/qsuite-gp/src/tree.rs",
            "fn ok() { let _ = (ExprKind::Ident, BuiltinField::from_ident); }\n",
        )
        self.write(
            "crates/qsuite-mining/src/clean.rs",
            "fn ok() { let _ = spec.referenced_builtins(); }\n"
            "#[cfg(test)]\nmod tests {\n"
            "    fn t() { let _ = (ExprKind::Ident, BuiltinField::from_ident); }\n"
            "}\n",
        )
        self.assertEqual(guards["check_factor_ast_lexical_scan"](), [])

        self.write(
            "crates/qsuite-mining/src/bad.rs",
            "fn scan() { match k { ExprKind::Ident(n) => BuiltinField::from_ident(n), _ => None } }\n",
        )
        errs = guards["check_factor_ast_lexical_scan"]()
        self.assertEqual(len(errs), 1)
        self.assertIn("crates/qsuite-mining/src/bad.rs", errs[0])

    def test_leaf_types_source_boundaries_guard(self):
        # Crate-local static data and #[cfg(test)] fixtures are allowed.
        self.write(
            "crates/qsuite-factor-types/src/ok.rs",
            'pub const DATA: &str = include_str!("data.json");\n'
            '#[cfg(test)]\n'
            'mod tests { const FIX: &str = include_str!("fixture.rs"); }\n',
        )
        self.assertEqual(guards["check_leaf_types_source_boundaries"](), [])

        # Cross-crate traversal, non-test source embedding, std::fs, and float #[allow] fail.
        self.write(
            "crates/qsuite-backtest-types/src/bad.rs",
            'use std::fs;\n'
            'pub const X: &str = include_str!("../../other/src/lib.rs");\n'
            'pub const Y: &str = include_str!("local.rs");\n'
            '#[allow(clippy::float_cmp)]\n'
            'pub fn f(a: f64, b: f64) -> bool { a == b }\n',
        )
        errs = guards["check_leaf_types_source_boundaries"]()
        self.assertTrue(any("std::fs" in e for e in errs))
        self.assertTrue(any("cross-crate include path" in e for e in errs))
        self.assertTrue(any("non-test source embedding" in e for e in errs))
        self.assertTrue(any("clippy::float_cmp" in e for e in errs))
