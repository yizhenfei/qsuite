use qsuite_core::{Board, SecurityIndustry, SecurityInfo, TradeDate};
use qsuite_ingest::{
    AuditEvent, AuditLog, AuditRecord, IndustryInputs,
    IndustryLevel::{self, *},
    IndustrySource::{self, *},
    Observation, RawCache, prepare_security_industry, reconcile_security_industry,
};
use serde_json::json;

const LIST: &str = "2022-01-04";
const MID: &str = "2022-04-21";
const CUTOFF: &str = "2022-07-05";
const FUTURE: &str = "2023-04-03";

fn day(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn stock() -> SecurityInfo {
    SecurityInfo::stock(
        "600000.SH".parse().unwrap(),
        Board::Main,
        "A",
        day(LIST),
        None,
    )
    .unwrap()
}

fn obs(
    source: IndustrySource,
    level: IndustryLevel,
    date: Option<&str>,
    name: &str,
) -> Observation {
    Observation {
        security_id: stock().security_id,
        source,
        level,
        effective_date: date.map(day),
        name: name.into(),
    }
}

fn build(inputs: &IndustryInputs, cutoff: &str) -> (Vec<SecurityIndustry>, Vec<AuditEvent>) {
    let dir = tempfile::tempdir().unwrap();
    let mut log = AuditLog::create(dir.path(), "build").unwrap();
    let rows =
        reconcile_security_industry(&[stock()], inputs, day(cutoff), Some(&mut log)).unwrap();
    let events = std::fs::read_to_string(log.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<AuditRecord>(line).unwrap().event)
        .collect();
    (rows, events)
}

#[test]
fn future_members_cannot_add_or_erase_history_or_change_audits() {
    for past in [
        vec![],
        vec![
            obs(Sw, Sector, Some(MID), "煤炭"),
            obs(Sw, Industry, Some(MID), "煤炭开采"),
        ],
        vec![
            obs(Sw, Sector, Some(LIST), "银行"),
            obs(Sw, Sector, Some(MID), "煤炭"),
        ],
        vec![
            obs(Sina, Sector, None, "银行"),
            obs(Sina, Industry, None, "股份制银行"),
        ],
        vec![
            obs(Sw, Sector, None, "银行"),
            obs(Sw, Industry, None, "股份制银行"),
        ],
    ] {
        let mut inputs = IndustryInputs {
            observations: past,
            ..Default::default()
        };
        let expected = build(&inputs, CUTOFF);
        if inputs.observations.is_empty() {
            assert!(expected.0.is_empty());
            assert!(matches!(
                &expected.1[..],
                [AuditEvent::IndustryUnassigned { .. }]
            ));
        }
        for (level, name) in [
            (Sector, "银行"),
            (Sector, "煤炭"),
            (Industry, "煤炭开采"),
            (Subindustry, "动力煤"),
        ] {
            inputs.observations.push(obs(Sw, level, Some(FUTURE), name));
            assert_eq!(
                build(&inputs, CUTOFF),
                expected,
                "{:?}",
                inputs.observations
            );
            inputs.observations.pop();
        }
        inputs.observations.extend([
            obs(Sw, Sector, Some(FUTURE), "银行"),
            obs(Sw, Industry, Some(FUTURE), "股份制银行"),
            obs(Sw, Sector, Some("2022-07-06"), "煤炭"),
        ]);
        inputs.observations.reverse();
        assert_eq!(build(&inputs, CUTOFF), expected);
    }
}

#[test]
fn cutoff_precedes_normalization_and_same_day_conflict_checks_at_every_level() {
    for level in [Sector, Industry, Subindustry] {
        let mut inputs = IndustryInputs::default();
        inputs
            .observations
            .push(obs(Sw, level, Some(FUTURE), "其他"));
        let absent = build(&IndustryInputs::default(), CUTOFF);
        assert_eq!(build(&inputs, CUTOFF), absent);
        inputs.observations = vec![
            obs(Sw, level, Some(FUTURE), "甲"),
            obs(Sw, level, Some(FUTURE), "乙"),
        ];
        for _ in 0..2 {
            assert_eq!(build(&inputs, CUTOFF), absent);
            let err =
                reconcile_security_industry(&[stock()], &inputs, day(FUTURE), None).unwrap_err();
            assert!(
                err.to_string()
                    .contains(&format!("conflicting Sw {level:?}"))
            );
            inputs.observations.reverse();
        }
    }
}

#[test]
fn one_effective_date_is_a_boundary_even_without_a_change_of_name() {
    for first in ["2022-07-04", CUTOFF, "2022-07-06"] {
        let mut inputs = IndustryInputs::default();
        for date in [first, first, FUTURE] {
            inputs.observations.extend([
                obs(Sw, Sector, Some(date), "银行Ⅰ"),
                obs(Sw, Industry, Some(date), "股份制银行Ⅱ"),
            ]);
        }
        let (rows, _) = build(&inputs, CUTOFF);
        assert_eq!(rows.len(), usize::from(day(first) <= day(CUTOFF)));
        let (later, _) = build(&inputs, FUTURE);
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].in_date, day(first));
        assert_eq!(later[0].out_date, None);
        assert_eq!(later[0].industry, "股份制银行");
        if !rows.is_empty() {
            assert_eq!(later, rows);
        }
    }
}

#[test]
fn late_rebuild_keeps_prior_dates_across_levels_and_delisting() {
    let mut security = stock();
    security.delist_date = Some(day(FUTURE));
    let inputs = IndustryInputs {
        observations: vec![
            obs(Sw, Industry, Some("2022-07-06"), "股份制银行"),
            obs(Sw, Sector, Some(CUTOFF), "银行"),
            obs(Sw, Sector, Some(MID), "煤炭"),
            obs(Sw, Industry, Some(MID), "煤炭开采"),
            obs(Sw, Subindustry, Some("2022-07-07"), "全国性股份制银行"),
            obs(Sw, Sector, Some(FUTURE), "钢铁"),
        ],
        ..Default::default()
    };
    let rows = reconcile_security_industry(&[security], &inputs, day(FUTURE), None).unwrap();
    let actual: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.in_date,
                r.out_date,
                r.sector.as_str(),
                r.industry.as_str(),
                r.subindustry.as_str(),
            )
        })
        .collect();
    assert_eq!(
        actual,
        [
            (day(MID), Some(day(CUTOFF)), "煤炭", "煤炭开采", "煤炭开采"),
            (day(CUTOFF), Some(day("2022-07-06")), "银行", "银行", "银行"),
            (
                day("2022-07-06"),
                Some(day("2022-07-07")),
                "银行",
                "股份制银行",
                "股份制银行"
            ),
            (
                day("2022-07-07"),
                Some(day(FUTURE)),
                "银行",
                "股份制银行",
                "全国性股份制银行"
            ),
        ]
    );
}

#[test]
fn future_sw_does_not_promote_f10_fallback_to_a_sector_vote() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let write = |name: &str, data: serde_json::Value| {
        cache
            .write(
                &format!("industry/{name}.json"),
                "fixture",
                200,
                &serde_json::to_vec(&data).unwrap(),
            )
            .unwrap();
    };
    for (level, code, name) in [
        ("sector", "801780", "银行"),
        ("industry", "801784", "股份制银行"),
        ("subindustry", "857111", "全国性股份制银行"),
    ] {
        write(
            &format!("sw/{level}_1"),
            json!({"data":{"count":1,"results":[{"swindexcode":code, "swindexname":name}]}}),
        );
        write(
            &format!("sw/{code}_1"),
            json!({"data":{"count":0,"results":[]}}),
        );
    }
    write("sina/nodes", json!([["银行", "", "sw_yx"]]));
    write("sina/sw_yx_1", json!([]));
    write(
        "f10/orginfo_1",
        json!({"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","EM2016":"钢铁-钢铁-普钢"}]}}),
    );
    let build = || prepare_security_industry(&cache, &[stock()], day(CUTOFF), None).unwrap();
    let absent = build();
    assert_eq!(absent[0].industry, "普钢");
    write(
        "sw/801780_1",
        json!({"data":{"count":1,"results":[{"stockcode":"600000","stockname":"A","beginningdate":FUTURE}]}}),
    );
    assert_eq!(build(), absent);
    let later = prepare_security_industry(&cache, &[stock()], day(FUTURE), None).unwrap();
    assert_eq!(later.len(), 2);
    assert_eq!(
        (
            later[0].in_date,
            later[0].out_date,
            later[0].industry.as_str()
        ),
        (day(LIST), Some(day(FUTURE)), "普钢")
    );
    assert_eq!(
        (later[1].in_date, later[1].sector.as_str()),
        (day(FUTURE), "银行")
    );
    // A dated L2 alone identifies its parent. A later L1 must not turn
    // the static F10 cross-check into an earlier competing L1.
    write(
        "sw/801784_1",
        json!({"data":{"count":1,"results":[{"stockcode":"600000","stockname":"A","beginningdate":MID}]}}),
    );
    let early = build();
    assert_eq!(
        (early[1].in_date, early[1].industry.as_str()),
        (day(MID), "股份制银行")
    );
    assert_eq!(
        prepare_security_industry(&cache, &[stock()], day(FUTURE), None).unwrap(),
        early
    );
}

#[test]
fn unresolved_conflict_leaves_a_gap_between_identical_classifications() {
    let inputs = IndustryInputs {
        observations: vec![
            obs(Sina, Sector, None, "银行"),
            obs(Eastmoney, Sector, Some(MID), "煤炭"),
            obs(Sw, Sector, Some(CUTOFF), "银行"),
        ],
        ..Default::default()
    };
    let (rows, log) = build(&inputs, CUTOFF);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].in_date, rows[0].out_date, rows[0].sector.as_str()),
        (day(LIST), Some(day(MID)), "银行")
    );
    assert_eq!(
        (rows[1].in_date, rows[1].out_date, rows[1].sector.as_str()),
        (day(CUTOFF), None, "银行")
    );
    assert!(log.iter().any(|e|matches!(e, AuditEvent::IndustryUnassigned{security_id, reason} if security_id=="600000.SH" && reason=="no reliable sector at 2022-04-21")));
}

#[test]
fn static_source_is_identifiable_even_when_its_segment_merges_with_dated_membership() {
    let mut inputs = IndustryInputs {
        observations: vec![
            obs(Sina, Sector, None, "银行"),
            obs(Sw, Sector, None, "银行"),
            obs(Sw, Sector, Some(MID), "银行"),
            obs(Sw, Sector, Some(CUTOFF), "煤炭"),
            obs(Sw, Sector, Some(FUTURE), "钢铁"),
        ],
        ..Default::default()
    };
    let (rows, audit) = build(&inputs, CUTOFF);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].in_date, rows[0].out_date, rows[0].sector.as_str()),
        (day(LIST), Some(day(CUTOFF)), "银行")
    );
    assert_eq!(
        (rows[1].in_date, rows[1].out_date, rows[1].sector.as_str()),
        (day(CUTOFF), None, "煤炭")
    );
    let sources: Vec<_> = audit
        .iter()
        .filter_map(|event| match event {
            AuditEvent::SpecialRuleApplied {
                key, rule, detail, ..
            } if rule == "industry_source" => Some((key.as_str(), detail.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(
        sources,
        [
            (
                "600000.SH/2022-01-04",
                "swsresearch: static Sector snapshot without membership date = 银行"
            ),
            (
                "600000.SH/2022-04-21",
                "swsresearch: Sector effective 2022-04-21 = 银行"
            ),
        ]
    );
    assert!(audit.iter().any(|event|matches!(event,AuditEvent::DiscrepancyResolved{key,chosen,dissenting_source,..} if key=="600000.SH/2022-07-05" && chosen=="煤炭" && dissenting_source=="sina")));
    inputs.observations.reverse();
    assert_eq!(build(&inputs, CUTOFF), (rows, audit));
}

#[test]
fn fallback_priority_is_local_to_each_interval_and_reports_the_static_source() {
    let mut inputs = IndustryInputs {
        observations: vec![obs(Sw, Sector, Some(MID), "煤炭")],
        baostock: vec![qsuite_ingest::BaoStockIndustryRow {
            security_id: stock().security_id,
            code_name: "A".into(),
            classification: "CSRC".into(),
            update_date: Some(day(FUTURE)),
            industry: "保险业".into(),
        }],
        ..Default::default()
    };
    for (em, csrc, source, sector, industry) in [
        (
            "钢铁-钢铁-普钢",
            "K70房地产业",
            "eastmoney.EM2016",
            "钢铁",
            "普钢",
        ),
        (
            "",
            "K70房地产业",
            "eastmoney.INDUSTRYCSRC1",
            "房地产",
            "房地产",
        ),
        ("", "", "baostock.CSRC", "非银金融", "保险"),
    ] {
        inputs
            .f10
            .insert(stock().security_id, (em.into(), csrc.into()));
        let (rows, log) = build(&inputs, CUTOFF);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            (
                rows[0].in_date,
                rows[0].out_date,
                rows[0].sector.as_str(),
                rows[0].industry.as_str()
            ),
            (day(LIST), Some(day(MID)), sector, industry)
        );
        assert_eq!(
            (rows[1].in_date, rows[1].out_date, rows[1].sector.as_str()),
            (day(MID), None, "煤炭")
        );
        assert!(
            matches!(&log[0],AuditEvent::SingleSourceFallback{source:s,reason,..} if s==source && reason=="static fallback at 2022-01-04 without membership date")
        );
    }
    inputs
        .observations
        .push(obs(Sw, Sector, Some("2021-12-13"), "银行"));
    let (rows, log) = build(&inputs, CUTOFF);
    assert_eq!(rows[0].sector, "银行");
    assert_eq!(rows[0].in_date, day(LIST));
    assert!(
        matches!(&log[0],AuditEvent::SingleSourceFallback{source,reason,..} if source=="swsresearch" && reason=="Sector effective 2021-12-13")
    );
}

#[test]
fn changing_later_members_never_moves_an_earlier_boundary_or_bridges_a_gap() {
    for first in [None, Some("银行")] {
        let mut inputs = IndustryInputs::default();
        if let Some(name) = first {
            inputs.observations.push(obs(Sina, Sector, None, name));
        }
        inputs.observations.push(obs(Sw, Sector, Some(MID), "煤炭"));
        let original = build(&inputs, CUTOFF);
        assert_eq!(original.0.len(), 1 + usize::from(first.is_some()));
        let last = original.0.last().unwrap();
        assert_eq!(
            (last.in_date, last.out_date, last.sector.as_str()),
            (day(MID), None, "煤炭")
        );
        for name in ["银行", "煤炭", "钢铁"] {
            inputs
                .observations
                .push(obs(Sw, Sector, Some(FUTURE), name));
            assert_eq!(build(&inputs, CUTOFF), original);
            let mut later = build(&inputs, FUTURE).0;
            assert_eq!(later.last().unwrap().sector, name);
            if name != "煤炭" {
                assert_eq!(later.pop().unwrap().in_date, day(FUTURE));
                assert_eq!(later.last_mut().unwrap().out_date.take(), Some(day(FUTURE)));
            }
            assert_eq!(later, original.0);
            inputs.observations.pop();
            assert_eq!(build(&inputs, FUTURE), original);
        }
    }
}
