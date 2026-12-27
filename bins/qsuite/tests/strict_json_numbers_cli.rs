use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Stdio},
    thread,
};
use tempfile::TempDir;

struct RawWireMock {
    dir: TempDir,
    listener: TcpListener,
}

impl RawWireMock {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("client.toml"),
            format!("default_profile='prod'\n[profiles.prod]\nurl='{url}/'\ntoken='secret'\n"),
        )
        .unwrap();
        Self { dir, listener }
    }

    fn qsuite_bin() -> PathBuf {
        std::env::var_os("QSUITE_TEST_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_qsuite")))
    }

    fn base_cli(&self) -> Command {
        let mut cmd = Command::new(Self::qsuite_bin());
        for k in ["PROFILE", "URL", "TOKEN", "STUDY"] {
            cmd.env_remove(format!("QSUITE_{k}"));
        }
        cmd.current_dir(self.dir.path())
            .env("QSUITE_CLIENT_CONFIG", self.dir.path().join("client.toml"))
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args(["--poll-ms", "1", "--json"]);
        cmd
    }

    fn run_ok_raw(
        &self,
        args: &[&str],
        stdin_bytes: Option<&[u8]>,
        replies: Vec<(&str, Value)>,
    ) -> (Value, Vec<String>) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut cmd = self.base_cli();
        cmd.args(args);
        if stdin_bytes.is_some() {
            cmd.stdin(Stdio::piped());
        }
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(bytes) = stdin_bytes {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(bytes).unwrap();
        }
        let mut raw_bodies = Vec::new();
        let started = std::time::Instant::now();
        let mut replies = replies.into_iter();
        loop {
            assert!(started.elapsed().as_secs() < 20, "timeout {args:?}");
            match listener.accept() {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if child.try_wait().unwrap().is_some() {
                        break;
                    }
                    thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(e) => panic!("{e}"),
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    let mut reader = BufReader::new(&socket);
                    let mut req_line = String::new();
                    reader.read_line(&mut req_line).unwrap();
                    let mut content_len = 0usize;
                    loop {
                        let mut hdr = String::new();
                        reader.read_line(&mut hdr).unwrap();
                        if hdr.trim().is_empty() {
                            break;
                        }
                        if let Some((k, v)) = hdr.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut raw_body = vec![0u8; content_len];
                    if content_len > 0 {
                        reader.read_exact(&mut raw_body).unwrap();
                        raw_bodies.push(String::from_utf8(raw_body).unwrap());
                    }
                    let (expected, reply) = replies
                        .next()
                        .unwrap_or_else(|| panic!("unexpected request: {req_line}"));
                    assert!(
                        req_line.starts_with(expected),
                        "expected {expected:?}, got {req_line:?}"
                    );
                    let payload = serde_json::to_vec(&reply).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload.len()
                    );
                    socket.write_all(resp.as_bytes()).unwrap();
                    socket.write_all(&payload).unwrap();
                }
            }
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "CLI failed for {args:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(replies.next().is_none(), "unconsumed mock replies");
        (serde_json::from_slice(&out.stdout).unwrap(), raw_bodies)
    }

    fn run_err_zero_http(&self, args: &[&str], stdin_bytes: Option<&[u8]>, expected_substr: &str) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut cmd = self.base_cli();
        cmd.args(args);
        if stdin_bytes.is_some() {
            cmd.stdin(Stdio::piped());
        }
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(bytes) = stdin_bytes {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(bytes).unwrap();
        }
        let started = std::time::Instant::now();
        loop {
            assert!(started.elapsed().as_secs() < 20, "timeout {args:?}");
            match listener.accept() {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if child.try_wait().unwrap().is_some() {
                        break;
                    }
                    thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(e) => panic!("{e}"),
                Ok(_) => panic!("CLI must fail before any HTTP request for {args:?}"),
            }
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            !out.status.success(),
            "expected CLI error for {args:?}, got success: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        let msg = serde_json::from_str::<Value>(&stdout)
            .ok()
            .and_then(|v| v["error"]["message"].as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("{stderr}\n{stdout}"));
        assert!(
            msg.contains(expected_substr),
            "expected error containing {expected_substr:?} for {args:?}, got: {msg:?}"
        );
    }
}

type CliRoute<'a> = (&'static str, Vec<&'a str>, Option<&'a [u8]>);

fn combine_mode_replies(mode: &str) -> Vec<(&'static str, Value)> {
    match mode {
        "--dry-run" => vec![(
            "POST /api/studies/s1/combine-runs/dry-run ",
            json!({"valid": true}),
        )],
        "--no-wait" => vec![(
            "POST /api/studies/s1/combine-runs ",
            json!({"task_id": 41, "status": "queued"}),
        )],
        "--wait" => vec![
            (
                "POST /api/studies/s1/combine-runs ",
                json!({"task_id": 42, "status": "queued"}),
            ),
            (
                "GET /api/tasks/42 ",
                json!({"task_id": 42, "status": "completed"}),
            ),
            (
                "GET /api/studies/s1/combine-runs/42 ",
                json!({"task_id": 42, "status": "completed", "result_factor_id": 99}),
            ),
        ],
        other => panic!("unexpected mode {other}"),
    }
}

#[test]
fn combine_fixed_weights_and_regular_decimals_across_all_four_inputs_and_three_modes() {
    let mock = RawWireMock::new();
    let payload_file = mock.dir.path().join("override.json");
    let file_str = payload_file.to_string_lossy().into_owned();
    let at_file = format!("@{file_str}");

    let fw_cases = [
        (
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":0.4,"4":4.3}}}}"#,
            &[r#""1":0.4"#, r#""4":4.3"#][..],
        ),
        (
            r#"{"linear":{"method":"fixed_weights","weights":{"1":0.59,"4":0.81}}}"#,
            &[r#""1":0.59"#, r#""4":0.81"#][..],
        ),
        (
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":4e-2,"4":4.3e-1}}}}"#,
            &[r#""method":"fixed_weights""#][..],
        ),
    ];

    for (raw, expected_snippets) in fw_cases {
        fs::write(&payload_file, raw).unwrap();
        for mode in ["--dry-run", "--no-wait", "--wait"] {
            let routes: [CliRoute<'_>; 4] = [
                (
                    "inline",
                    vec!["combine", "run", "--study", "s1", "--overrides", raw, mode],
                    None,
                ),
                (
                    "file",
                    vec![
                        "combine",
                        "run",
                        "--study",
                        "s1",
                        "--overrides-file",
                        &file_str,
                        mode,
                    ],
                    None,
                ),
                (
                    "@path",
                    vec![
                        "combine",
                        "run",
                        "--study",
                        "s1",
                        "--overrides",
                        &at_file,
                        mode,
                    ],
                    None,
                ),
                (
                    "@-",
                    vec!["combine", "run", "--study", "s1", "--overrides", "@-", mode],
                    Some(raw.as_bytes()),
                ),
            ];
            for (route_name, args, stdin) in routes {
                let (_, raw_bodies) = mock.run_ok_raw(&args, stdin, combine_mode_replies(mode));
                assert_eq!(raw_bodies.len(), 1, "{route_name} {mode}");
                let wire = &raw_bodies[0];
                assert!(
                    !wire.contains("$serde_json::private::Number"),
                    "leaked arbitrary_precision wrapper on {route_name} {mode}: {wire}"
                );
                for snippet in expected_snippets {
                    assert!(
                        wire.contains(snippet),
                        "missing {snippet} in wire on {route_name} {mode}: {wire}"
                    );
                }
                let parsed: Value = serde_json::from_str(wire).unwrap();
                assert!(
                    parsed["combine_config"]["linear"]["weights"]["1"].is_number(),
                    "weight 1 must be JSON number: {wire}"
                );
                assert!(
                    parsed["combine_config"]["linear"]["weights"]["4"].is_number(),
                    "weight 4 must be JSON number: {wire}"
                );
            }
        }
    }

    // Non-fixed regular combine algorithm with decimal clip_sigma=2.5 across all 4 inputs x 3 modes.
    let regular_raw = r#"{"linear":{"method":"winsor_zscore","clip_sigma":2.5}}"#;
    fs::write(&payload_file, regular_raw).unwrap();
    for mode in ["--dry-run", "--no-wait", "--wait"] {
        let routes: [CliRoute<'_>; 4] = [
            (
                "inline",
                vec![
                    "combine",
                    "run",
                    "--study",
                    "s1",
                    "--factor-set",
                    "1",
                    "--overrides",
                    regular_raw,
                    mode,
                ],
                None,
            ),
            (
                "file",
                vec![
                    "combine",
                    "run",
                    "--study",
                    "s1",
                    "--factor-set",
                    "1",
                    "--overrides-file",
                    &file_str,
                    mode,
                ],
                None,
            ),
            (
                "@path",
                vec![
                    "combine",
                    "run",
                    "--study",
                    "s1",
                    "--factor-set",
                    "1",
                    "--overrides",
                    &at_file,
                    mode,
                ],
                None,
            ),
            (
                "@-",
                vec![
                    "combine",
                    "run",
                    "--study",
                    "s1",
                    "--factor-set",
                    "1",
                    "--overrides",
                    "@-",
                    mode,
                ],
                Some(regular_raw.as_bytes()),
            ),
        ];
        for (route_name, args, stdin) in routes {
            let (_, raw_bodies) = mock.run_ok_raw(&args, stdin, combine_mode_replies(mode));
            let wire = &raw_bodies[0];
            assert!(
                !wire.contains("$serde_json::private::Number"),
                "leaked wrapper on winsor_zscore {route_name} {mode}: {wire}"
            );
            assert!(
                wire.contains(r#""clip_sigma":2.5"#),
                "expected raw JSON number clip_sigma=2.5 on {route_name} {mode}, got: {wire}"
            );
            assert!(
                wire.contains(r#""factor_set_id":1"#),
                "expected factor_set_id=1 on {route_name} {mode}, got: {wire}"
            );
        }
    }
}

#[test]
fn shared_factor_set_preview_and_create_emit_raw_json_numbers_not_wrapper_objects() {
    let mock = RawWireMock::new();
    let legal_filter = r#"{"accepted_only":true,"max_factors":2,"min_ir":-100.0}"#;
    let legal_file = mock.dir.path().join("filter.json");
    fs::write(&legal_file, legal_filter).unwrap();
    let at_legal = format!("@{}", legal_file.display());

    // factor-set preview across inline, @path, @-: verify outbound wire JSON (not just HTTP 200).
    for (route, arg, stdin) in [
        ("inline", legal_filter, None),
        ("@path", at_legal.as_str(), None),
        ("@-", "@-", Some(legal_filter.as_bytes())),
    ] {
        let (_, raw_bodies) = mock.run_ok_raw(
            &["factor-set", "preview", "--study", "s1", "--filter", arg],
            stdin,
            vec![(
                "POST /api/studies/s1/factor-sets/preview ",
                json!({"factors": []}),
            )],
        );
        let wire = &raw_bodies[0];
        assert!(
            !wire.contains("$serde_json::private::Number"),
            "factor-set preview {route} leaked arbitrary_precision wrapper: {wire}"
        );
        assert!(
            wire.contains(r#""min_ir":-100.0"#),
            "factor-set preview {route} must emit numeric min_ir: {wire}"
        );
        assert!(
            wire.contains(r#""max_factors":2"#),
            "factor-set preview {route} must emit integer max_factors: {wire}"
        );
    }

    // factor-set create --spec across inline, @path, @-: verify outbound wire JSON.
    let legal_spec =
        r#"{"accepted_only":true,"exact_orthogonal":true,"max_factors":3,"min_ir":-100.0}"#;
    let spec_file = mock.dir.path().join("spec.json");
    fs::write(&spec_file, legal_spec).unwrap();
    let at_spec = format!("@{}", spec_file.display());
    for (route, arg, stdin) in [
        ("inline", legal_spec, None),
        ("@path", at_spec.as_str(), None),
        ("@-", "@-", Some(legal_spec.as_bytes())),
    ] {
        let (_, raw_bodies) = mock.run_ok_raw(
            &[
                "factor-set",
                "create",
                "--study",
                "s1",
                "--name",
                "derived0",
                "--spec",
                arg,
            ],
            stdin,
            vec![(
                "POST /api/studies/s1/factor-sets ",
                json!({"id": 2, "status": "ready"}),
            )],
        );
        let wire = &raw_bodies[0];
        assert!(
            !wire.contains("$serde_json::private::Number"),
            "factor-set create {route} leaked arbitrary_precision wrapper: {wire}"
        );
        assert!(
            wire.contains(r#""min_ir":-100.0"#),
            "factor-set create {route} must emit numeric min_ir: {wire}"
        );
    }

    // Duplicate keys on factor-set preview & create --spec across inline, @path, @- fail before HTTP.
    let dup_filter = r#"{"min_ir":0.5,"min_ir":1.0}"#;
    let dup_filter_file = mock.dir.path().join("dup_filter.json");
    fs::write(&dup_filter_file, dup_filter).unwrap();
    let at_dup_filter = format!("@{}", dup_filter_file.display());
    for (arg, stdin) in [
        (dup_filter, None),
        (at_dup_filter.as_str(), None),
        ("@-", Some(dup_filter.as_bytes())),
    ] {
        mock.run_err_zero_http(
            &["factor-set", "preview", "--study", "s1", "--filter", arg],
            stdin,
            "duplicate JSON key \"min_ir\"",
        );
    }

    let dup_spec = r#"{"exact_orthogonal":true,"exact_orthogonal":true}"#;
    let dup_spec_file = mock.dir.path().join("dup_spec.json");
    fs::write(&dup_spec_file, dup_spec).unwrap();
    let at_dup_spec = format!("@{}", dup_spec_file.display());
    for (arg, stdin) in [
        (dup_spec, None),
        (at_dup_spec.as_str(), None),
        ("@-", Some(dup_spec.as_bytes())),
    ] {
        mock.run_err_zero_http(
            &[
                "factor-set",
                "create",
                "--study",
                "s1",
                "--name",
                "fs_dup",
                "--spec",
                arg,
            ],
            stdin,
            "duplicate JSON key \"exact_orthogonal\"",
        );
    }
}

#[test]
fn numeric_precision_scientific_near_neighbor_integer_bounds_nested_and_anti_guessing() {
    let mock = RawWireMock::new();

    // 1. Decimals, scientific, near-neighbors, integer boundaries, nested objects & arrays.
    let numeric_payloads = [
        (
            "ints",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":4,"4":43}}}}"#,
            r#""1":4"#,
            r#""4":43"#,
        ),
        (
            "decimals_401_599",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":0.401,"4":0.599}}}}"#,
            r#""1":0.401"#,
            r#""4":0.599"#,
        ),
        (
            "near_neighbor_43",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":4,"4":43.00000000000001}}}}"#,
            r#""1":4"#,
            r#""4":43.00000000000001"#,
        ),
        (
            "near_neighbor_1",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":1.000000000000009,"4":2}}}}"#,
            r#""1":1.000000000000009"#,
            r#""4":2"#,
        ),
        (
            "near_neighbor_03",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":0.30000000000000004,"4":0.6}}}}"#,
            r#""1":0.30000000000000004"#,
            r#""4":0.6"#,
        ),
        (
            "subnormal_5e_324",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":5e-324,"4":1}}}}"#,
            r#""1":5e-324"#,
            r#""4":1"#,
        ),
        (
            "u53_boundary_ints",
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":9007199254740993,"4":9007199254740994}}}}"#,
            r#""1":9007199254740993"#,
            r#""4":9007199254740994"#,
        ),
        (
            "i64_u64_bounds_nested_array",
            r#"{"factor_set_id":1,"description":"ok \uD83D\uDE00","tags":["a","b"],"combine_config":{"nested":{"empty_obj":{},"empty_arr":[],"bools":[true,false,null],"bounds":[-9223372036854775808,9223372036854775807,18446744073709551615,0,-1,4e-200,4e+200,1e-150,1e+150]}}}"#,
            r#"-9223372036854775808"#,
            r#"18446744073709551615"#,
        ),
    ];

    for (name, raw, expect_a, expect_b) in numeric_payloads {
        let (_, raw_bodies) = mock.run_ok_raw(
            &[
                "combine",
                "run",
                "--study",
                "s1",
                "--overrides",
                raw,
                "--dry-run",
            ],
            None,
            combine_mode_replies("--dry-run"),
        );
        let wire = &raw_bodies[0];
        assert!(
            !wire.contains("$serde_json::private::Number"),
            "case {name} leaked wrapper: {wire}"
        );
        assert!(
            wire.contains(expect_a),
            "case {name} missing {expect_a}: {wire}"
        );
        assert!(
            wire.contains(expect_b),
            "case {name} missing {expect_b}: {wire}"
        );
    }

    // High-precision decimal & underflow-to-zero exponent: unconditionally preserved verbatim
    // (bins/qsuite explicitly enables serde_json/arbitrary_precision matching release builds).
    let hp_raw = r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":0.12345678901234567,"4":1e-324}}}}"#;
    let (_, hp_bodies) = mock.run_ok_raw(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            hp_raw,
            "--dry-run",
        ],
        None,
        combine_mode_replies("--dry-run"),
    );
    let hp_wire = &hp_bodies[0];
    assert!(
        !hp_wire.contains("$serde_json::private::Number"),
        "high-precision case leaked wrapper: {hp_wire}"
    );
    assert!(
        hp_wire.contains(r#""1":0.12345678901234567"#),
        "must preserve exact decimal token without f64 drift: {hp_wire}"
    );
    assert!(
        hp_wire.contains(r#""4":1e-324"#),
        "must preserve exact 1e-324 token: {hp_wire}"
    );

    // 2. Anti-guessing: literal "$serde_json::private::Number" object key & numeric strings MUST stay object/string.
    let literal_obj_raw = r#"{"factor_set_id":1,"combine_config":{"literal_wrapper":{"$serde_json::private::Number":"0.4"},"numeric_str":"0.4","int_str":"43"}}"#;
    let (_, lit_bodies) = mock.run_ok_raw(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            literal_obj_raw,
            "--dry-run",
        ],
        None,
        combine_mode_replies("--dry-run"),
    );
    let lit_wire = &lit_bodies[0];
    assert!(
        lit_wire.contains(r#""literal_wrapper":{"$serde_json::private::Number":"0.4"}"#),
        "user object with literal $serde_json::private::Number key must remain an object, never guessed into a number: {lit_wire}"
    );
    assert!(
        lit_wire.contains(r#""numeric_str":"0.4""#),
        "numeric string must remain a string: {lit_wire}"
    );
    assert!(
        lit_wire.contains(r#""int_str":"43""#),
        "integer string must remain a string: {lit_wire}"
    );

    // Duplicate literal "$serde_json::private::Number" key must be rejected pre-HTTP.
    mock.run_err_zero_http(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            r#"{"combine_config":{"x":{"$serde_json::private::Number":"0.4","$serde_json::private::Number":"0.5"}}}"#,
            "--dry-run",
        ],
        None,
        r#"duplicate JSON key "$serde_json::private::Number""#,
    );

    // 3. Strict RFC 8259 grammar, recursion depth, duplicate/escaped/equivalent keys, and size limits.
    let syntax_errors = [
        (r#"{"a":01}"#, "invalid number"),
        (r#"{"a":1.}"#, "invalid number"),
        (r#"{"a":1e}"#, "invalid number"),
        (r#"{"a":-}"#, "invalid number"),
        (r#"{"a":tru}"#, "expected ident"),
        (r#"{"a":1} trailing"#, "trailing characters"),
        (r#"{1:2}"#, "key must be a string"),
        (r#"{"a" 1}"#, "expected `:`"),
        (r#"{"a":1 "b":2}"#, "expected `,` or `}`"),
        (r#"{"a":1"#, "EOF while parsing an object"),
        (r#"{"a":[1 2]}"#, "expected `,` or `]`"),
        (r#"{"a":[1"#, "EOF while parsing a list"),
        ("{\"a\":\"line1\nline2\"}", "control character"),
        ("{\n  \"a\": \"\\x\"\n}", "at line 2"),
        (r#"{"a":"unterminated\"#, "EOF while parsing a string"),
        (r#"{"a":"unterminated"#, "EOF while parsing a string"),
        (r#"{"a":?}"#, "expected value"),
        ("", "EOF while parsing a value"),
        (
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"1":2,"\u0031":5,"3":1}}}}"#,
            r#"duplicate JSON key "1""#,
        ),
        (
            r#"{"combine_config":{"linear":{"method":"fixed_weights","weights":{"01":1,"+1":2,"3":1}}}}"#,
            "duplicate factor id 1 in combine_config.linear.weights",
        ),
    ];
    for (bad, expect) in syntax_errors {
        mock.run_err_zero_http(
            &[
                "combine",
                "run",
                "--study",
                "s1",
                "--overrides",
                bad,
                "--dry-run",
            ],
            None,
            expect,
        );
    }

    // Recursion depth > 128 rejected cleanly (object & array).
    let deep_obj = format!(
        "{}{}",
        "{\"a\":".repeat(130),
        "1".to_owned() + &"}".repeat(130)
    );
    mock.run_err_zero_http(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            &deep_obj,
            "--dry-run",
        ],
        None,
        "recursion limit exceeded",
    );
    let deep_arr = format!("{}{}", "[".repeat(130), "]".repeat(130));
    mock.run_err_zero_http(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            &deep_arr,
            "--dry-run",
        ],
        None,
        "recursion limit exceeded",
    );

    // Original 1 MiB file & stdin limits preserved.
    let huge = vec![b' '; 1024 * 1024 + 16];
    let huge_path = mock.dir.path().join("huge.json");
    fs::write(&huge_path, &huge).unwrap();
    mock.run_err_zero_http(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides-file",
            huge_path.to_str().unwrap(),
            "--dry-run",
        ],
        None,
        "exceeds 1 MiB limit",
    );
    mock.run_err_zero_http(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            "@-",
            "--dry-run",
        ],
        Some(&huge),
        "exceeds 1 MiB limit",
    );
}
