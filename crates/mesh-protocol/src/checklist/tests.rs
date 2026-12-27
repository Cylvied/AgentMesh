use super::*;

#[test]
fn logical_digest_and_totals_keep_order_and_multiplicity() {
    let list = Checklist::parse(br#"{"version":1,"items":[13,7,13,0]}"#).unwrap();
    assert_eq!(list.len(), 4);
    assert!(!list.is_empty());
    assert!(!format!("{list:?}").contains("13"));
    assert_eq!(
        list.digest(),
        "7c5a1410fd16b2187ee7f7e210c0103e248036b389d4adf504d65cf44b59418b"
    );
    let copy = Checklist::parse(br#"   { "items": [13, 7, 13, 0], "version": 1 } "#).unwrap();
    assert_eq!(list.digest(), copy.digest());
    let result = list.run();
    assert_eq!(
        result,
        Summary {
            count: 4,
            distinct: 3,
            sum: 33,
            sum_squares: 387
        }
    );
    assert!(result.valid());
    let reordered = Checklist::parse(br#"{"version":1,"items":[0,7,13,13]}"#).unwrap();
    let unique = Checklist::parse(br#"{"version":1,"items":[13,7,0]}"#).unwrap();
    assert_ne!(reordered.digest(), list.digest());
    assert_ne!(unique.digest(), list.digest());
    assert_eq!(reordered.run(), result);
    assert_eq!(
        unique.run(),
        Summary {
            count: 3,
            distinct: 3,
            sum: 20,
            sum_squares: 218
        }
    );
}

#[test]
fn strict_input_has_no_extra_fields_or_alternate_operations() {
    for bad in [
        "",
        "null",
        r#"[1,[1]]"#,
        r#"{"items":[1]}"#,
        r#"{"version":1,"items":[]}"#,
        r#"{"version":2,"items":[1]}"#,
        r#"{"version":1,"items":[1],"version":1}"#,
        r#"{"version":1,"items":[1],"items":[2]}"#,
        r#"{"version":1,"items":[1],"command":"extra"}"#,
        r#"{"version":1,"items":[-1]}"#,
        r#"{"version":1,"items":[1000001]}"#,
        r#"{"version":1,"items":[1.0]}"#,
        r#"{"version":1,"items":[1e1]}"#,
        r#"{"version":1,"items":["1"]}"#,
        r#"{"version":1,"items":[false]}"#,
        r#"{"version":1,"items":[1]}{}"#,
        "\u{feff}{\"version\":1,\"items\":[1]}",
    ] {
        assert!(Checklist::parse(bad.as_bytes()).is_none());
    }
    assert!(Checklist::parse(&[0xff, 0xfe]).is_none());
}

#[test]
fn independent_verification_rejects_plausible_reports_from_other_inputs() {
    let list = Checklist::parse(br#"{"version":1,"items":[13,7,13,0]}"#).unwrap();
    let expected = list.run();
    assert!(list.verifies(&expected));
    let other = Checklist::parse(br#"{"version":1,"items":[12,9,12,0]}"#).unwrap();
    let wrong = other.run();
    assert_eq!(wrong.sum, expected.sum);
    assert_ne!(wrong.sum_squares, expected.sum_squares);
    for report in [
        wrong,
        Summary {
            count: 5,
            ..expected
        },
        Summary {
            distinct: 4,
            ..expected
        },
        Summary {
            sum: 35,
            ..expected
        },
    ] {
        assert!(report.valid());
        assert!(!list.verifies(&report));
    }
}

#[test]
fn input_and_result_limits_cover_all_maxima() {
    fn many(n: usize) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({"version":1,"items":vec![MAX_VALUE;n]})).unwrap()
    }
    assert!(Checklist::parse(&many(MAX_ITEMS + 1)).is_none());
    let mut raw = many(MAX_ITEMS);
    raw.resize(MAX_BYTES, b' ');
    let list = Checklist::parse(&raw).unwrap();
    let result = list.run();
    assert_eq!(
        result,
        Summary {
            count: 1024,
            distinct: 1,
            sum: 1_024_000_000,
            sum_squares: 1_024_000_000_000_000
        }
    );
    assert!(result.valid());
    assert!(list.verifies(&result));
    raw.push(b' ');
    assert!(Checklist::parse(&raw).is_none());
    let mut entries = Vec::new();
    for item in 0..MAX_ITEMS as u32 {
        entries.push(item);
    }
    let low = Checklist {
        items: entries.clone(),
    }
    .run();
    assert_eq!(low.distinct, MAX_ITEMS);
    assert!(low.valid());
    let high = Checklist {
        items: entries.iter().map(|n| MAX_VALUE as u32 - n).collect(),
    }
    .run();
    assert_eq!(high.distinct, MAX_ITEMS);
    assert!(high.valid());
    let zero = Checklist::parse(br#"{"version":1,"items":[0]}"#).unwrap();
    assert!(zero.run().valid());
    assert!(zero.verifies(&zero.run()));
}

#[test]
fn reports_reject_unknown_fields_bad_counts_and_unbounded_arithmetic() {
    let one = Summary {
        count: 1,
        distinct: 1,
        sum: 2,
        sum_squares: 4,
    };
    assert!(one.valid());
    let encoded = serde_json::to_vec(&one).unwrap();
    assert_eq!(serde_json::from_slice::<Summary>(&encoded).unwrap(), one);
    assert!(serde_json::from_str::<Summary>(
        r#"{"count":1,"distinct":1,"sum":2,"sum_squares":4,"claim":"other"}"#
    )
    .is_err());
    for bad in [
        Summary { count: 0, ..one },
        Summary {
            count: usize::MAX,
            ..one
        },
        Summary { distinct: 0, ..one },
        Summary {
            distinct: usize::MAX,
            ..one
        },
        Summary {
            sum: u64::MAX,
            ..one
        },
        Summary {
            sum_squares: u64::MAX,
            ..one
        },
        Summary {
            count: 2,
            distinct: 2,
            sum: 4,
            sum_squares: 8,
        },
        Summary {
            count: 3,
            distinct: 3,
            sum: 1,
            sum_squares: 1,
        },
        Summary {
            count: 3,
            distinct: 1,
            sum: 2,
            sum_squares: 4,
        },
        Summary {
            count: 2,
            distinct: 2,
            sum: 3,
            sum_squares: 6,
        },
    ] {
        assert!(!bad.valid());
    }
}
