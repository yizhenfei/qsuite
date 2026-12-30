use qsuite_core::cne5::Cne5Day;
use qsuite_risk_cne5::codec::{decode_daily, encode_daily};

fn day(date: &str) -> Cne5Day {
    Cne5Day {
        date: date.parse().unwrap(),
        styles: std::array::from_fn(|k| k as f32),
        r2_total: 0.25,
        raw_ic_1d: Some(-0.02),
        pure_ic_1d: None,
        fm_ret: Some(0.001),
    }
}

#[test]
fn column_major_curve_preserves_nulls_and_leap_days() {
    let mut days = [day("2024-02-29"), day("2024-03-01")];
    days[1].styles[0] = -0.5;
    days[1].raw_ic_1d = None;
    days[1].pure_ic_1d = Some(0.1);
    days[1].fm_ret = None;
    let bytes = encode_daily(&days).unwrap();
    assert_eq!(&bytes[..12], b"CNE5D1\0\x01\x02\0\0\0");
    let raw = zstd::decode_all(&bytes[12..]).unwrap();
    assert_eq!(raw.len(), 120);
    assert_eq!(raw[..4], 20240229i32.to_le_bytes());
    assert_eq!(raw[4..8], 20240301i32.to_le_bytes());
    assert_eq!(raw[12..16], (-0.5f32).to_le_bytes());
    assert_eq!(raw[104..108], 0x7fc0_0000u32.to_le_bytes());
    let (start, end) = (days[0].date, days[1].date);
    assert_eq!(decode_daily(&bytes, start, end).unwrap(), days);
    assert!(
        decode_daily(&encode_daily(&[]).unwrap(), start, end)
            .unwrap()
            .is_empty()
    );
    assert!(decode_daily(&bytes, start, start).is_err());
    assert!(decode_daily(&bytes, end, start).is_err());
    assert!(decode_daily(&bytes, "2024-02-27".parse().unwrap(), start).is_err());
    assert!(decode_daily(&bytes, end, "2024-03-02".parse().unwrap()).is_err());
    assert!(encode_daily(&[days[0].clone(), days[0].clone()]).is_err());
    days[1].pure_ic_1d = Some(f32::NAN);
    assert!(encode_daily(&days).is_err());
    days[1].styles[0] = f32::INFINITY;
    assert!(encode_daily(&days).is_err());
}

#[test]
fn bounded_decoder_rejects_malformed_payloads_and_noncanonical_nulls() {
    let days = [day("2024-06-17"), day("2024-06-18")];
    let bytes = encode_daily(&days).unwrap();
    let check = |b: &[u8]| decode_daily(b, days[0].date, days[1].date).is_err();
    assert!(check(&bytes[..12]));
    assert!(check(&bytes[1..]));
    assert!(check(&bytes[..bytes.len() - 1]));
    let original = zstd::decode_all(&bytes[12..]).unwrap();
    let pack = |raw: &[u8]| {
        let mut data = bytes[..12].to_vec();
        zstd::stream::copy_encode(raw, &mut data, 3).unwrap();
        data
    };
    assert!(check(&pack(&original[..119])));
    assert!(check(&pack(&[0; 1024])));
    for (offset, bits) in [
        (0, 20240230),
        (4, 20240617),
        (8, f32::NAN.to_bits()),
        (88, f32::NEG_INFINITY.to_bits()),
        (96, f32::INFINITY.to_bits()),
        (104, 0x7fc0_0001),
        (112, f32::NEG_INFINITY.to_bits()),
    ] {
        let mut raw = original.clone();
        raw[offset..offset + 4].copy_from_slice(&bits.to_le_bytes());
        assert!(check(&pack(&raw)));
    }
}
