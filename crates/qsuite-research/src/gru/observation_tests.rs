use super::*;

#[test]
fn resumed_shards_report_original_fold_ranges_and_continuation_offset() {
    let mut source = GruShardSource {
        eval: EvalConfig::new("2025-01-02".parse().unwrap()),
        gru_config: GruTrainConfig::default(),
        extra_factors: Vec::new(),
        device_preference: DevicePreference::Cpu,
        factor_set_slices: Vec::new(),
        fold_index_offset: 14,
        all_ranges: vec![0..3, 3..6, 6..9, 9..11],
        pending_indices: vec![1, 3],
        total_folds: 11,
        seeds: 1,
    };
    for (index, (start, end)) in [(3, 6), (9, 11)].into_iter().enumerate() {
        let req = source.build_request(index).unwrap();
        let action = observe::Action::new(&req);
        assert_eq!(action.action, "shard");
        assert_eq!(
            (action.fold_start, action.fold_end),
            (Some(start), Some(end))
        );
        assert_eq!((action.total_folds, action.offset), (Some(11), Some(14)));
        assert_eq!(action.seeds, Some(source.gru_config.gru.seeds.len()));
    }
}
