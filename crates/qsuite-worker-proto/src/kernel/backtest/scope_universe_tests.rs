use super::model_tests::Fixture;
use super::*;
use qsuite_core::{IndexConstituent, SecurityInfo};
use qsuite_factor_types::combine::PredictScope;
use qsuite_strategy_sdk::{
    BarOpenContext, BaseContext, NoParams, OrderType, Qty, Strategy, StrategyMeta, StrategyResult,
    Symbol, TradingContext,
};

const LARGE: &str = "000300.SH";
const SMALL: &str = "000905.SH";
const WINDOW: (usize, usize) = (25, 46);
const SWITCH: usize = 34;

pub(super) fn two_indices() -> Fixture {
    // Each pool fits in Fixture::check_hot's six-row daily export, so it compares
    // every score against an independent export as well as a cold projection.
    let mut fixture = Fixture::with_width(12);
    let first = fixture.dates[0];
    let change = fixture.dates[SWITCH];
    let indices = [SecurityInfo::index(SMALL.parse().unwrap(), SMALL, first, None).unwrap()];
    let mut members = Vec::new();
    for (name, large) in [(LARGE, true), (SMALL, false)] {
        let index = name.parse().unwrap();
        for col in 0..12 {
            let id = format!("600{col:03}.SH").parse().unwrap();
            let swap = matches!(col, 0 | 6);
            if (col < 6) == large {
                members
                    .push(IndexConstituent::new(index, id, first, swap.then_some(change)).unwrap());
            } else if swap {
                members.push(IndexConstituent::new(index, id, change, None).unwrap());
            }
        }
    }
    fixture
        .store
        .publish_index_snapshot(None, &indices, &[], &members)
        .unwrap();
    fixture.manifest =
        MarketSnapshotBase::resolve_window(&fixture.store, fixture.dates[10], fixture.dates[40], 5)
            .unwrap()
            .manifest_id;
    fixture
}

#[derive(Default)]
struct DualSlotStrategy {
    observations: [Vec<Vec<(Symbol, u64)>>; 2],
}

impl Strategy for DualSlotStrategy {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "test-scoped-signals".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        for (i, (slot, stable)) in [("large", "600001.SH"), ("small", "600007.SH")]
            .into_iter()
            .enumerate()
        {
            let scores = ctx.factors(slot);
            self.observations[i].push(
                scores
                    .iter()
                    .map(|score| (score.symbol, score.value.to_bits()))
                    .collect(),
            );
            if let Some(signal) = scores.iter().find(|s| s.symbol.as_str() == stable) {
                let qty = if ctx.trade_day_index().is_multiple_of(2) {
                    if signal.value.is_sign_positive() {
                        200
                    } else {
                        100
                    }
                } else {
                    0
                };
                ctx.order_target_qty(signal.symbol, Qty::shares(qty), OrderType::Market)?;
            }
        }
        Ok(())
    }
}

#[test]
fn scoped_models_keep_distinct_signals_across_dual_slot_backtest_cache_and_export() {
    let fixture = two_indices();
    let (base, bytes) = fixture.linear(Some(3.0));
    let model = |code: &str, predict: PredictScope| {
        let mut source = base.clone();
        let WireFactorSource::Combine {
            train_universe,
            sampling: Some(policy),
            ..
        } = &mut source
        else {
            unreachable!()
        };
        *train_universe = code.parse().unwrap();
        policy.scope_universe = Some(code.into());
        policy.predict_scope = predict;
        source.validate_combine_projection().unwrap();
        source
    };
    let mut mismatched = model(LARGE, PredictScope::Filtered);
    if let WireFactorSource::Combine { train_universe, .. } = &mut mismatched {
        *train_universe = SMALL.parse().unwrap();
    }
    assert!(mismatched.validate_combine_projection().is_err());

    // Identical model bytes and dates, differing only by scope or prediction mode.
    let sources = [
        model(LARGE, PredictScope::Filtered),
        model(SMALL, PredictScope::Filtered),
        model(LARGE, PredictScope::All),
    ];
    let cache = Arc::default();
    let [large, small, all] = sources.each_ref().map(|source| {
        let (table, origin, calls) = fixture.resolve(&cache, source, &bytes, WINDOW).unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert!(calls > 0);
        table
    });
    for source in &sources {
        fixture.check_hot(&cache, source, &bytes, WINDOW);
    }
    assert_eq!(all.slice_on(fixture.dates[SWITCH]).len(), 12);
    let trade = |legs: &[(&str, &Arc<DailyFactorTable>)]| {
        let mut cfg = BacktestConfig::new(fixture.dates[WINDOW.0], fixture.dates[WINDOW.1]);
        cfg.lookback_days = 5;
        for &(slot, table) in legs {
            bind_slots(&mut cfg.factors, vec![slot.into()], Arc::clone(table)).unwrap();
        }
        let mut strategy = DualSlotStrategy::default();
        let run =
            BacktestEngine::run(&fixture.store, cfg, &mut strategy, &BTreeMap::new()).unwrap();
        assert!(run.fills.len() >= 2);
        (strategy.observations, run.fills.len())
    };
    let (dual, fills) = trade(&[("large", &large), ("small", &small)]);
    let (a, fills_a) = trade(&[("large", &large)]);
    let (b, fills_b) = trade(&[("small", &small)]);
    assert_eq!(fills, fills_a + fills_b);
    assert_eq!(dual[0], a[0]);
    assert_eq!(dual[1], b[1]);
    for (slot, table) in [large, small].iter().enumerate() {
        let open = &dual[slot];
        assert_eq!(open.len(), WINDOW.1 - WINDOW.0 + 1);
        for (scores, day) in open.iter().zip(WINDOW.0 - 1..WINDOW.1) {
            let expected: Vec<_> = table
                .slice_on(fixture.dates[day])
                .iter()
                .map(|s| (s.symbol, s.value.to_bits()))
                .collect();
            assert_eq!(scores, &expected);
            // After suspension on days 29–31 the second fold first has a
            // usable feature for stock 2 on day 33.
            let symbols = (0..12)
                .filter(|&col| {
                    let swap = matches!(col, 0 | 6) && day >= SWITCH;
                    let available = col != 2 || !(29..33).contains(&day);
                    available && ((col / 6 == slot) != swap)
                })
                .map(|col| Symbol::from_str(&format!("600{col:03}.SH")))
                .collect::<Vec<_>>();
            assert_eq!(
                scores.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
                symbols,
                "slot={slot} day={day}"
            );
        }
    }
}
