use super::*;
use crate::{
    handoff::{self, Statement, Station},
    project::{id, Change, Query},
};
use serde_json::json;

const KEY: [u8; 32] = [7; 32];

fn fixture() -> (Grant, Stop, Vec<Review>) {
    let station = |host: &str| Station {
        host: host.into(),
        node: format!("node-{host}"),
        pin: sha256_hex(host.as_bytes()),
    };
    let grant = Grant {
        version: VERSION,
        scope: SCOPE.into(),
        epoch: 1,
        origin: station("mac"),
        partner: station("win"),
    };
    let mut image = Image {
        primary: Some("12345678".into()),
        ..Image::default()
    };
    let checkpoint = Leader::new(1, 2, &image).unwrap();
    image.paused = true;
    image.reviews = (1..=PAGE + 1)
        .map(|n| Review {
            commit: format!("{n:064x}"),
            seen: n == 1,
        })
        .collect();
    let stop = Stop {
        history: grant.history(),
        previous: sha256_hex(b"previous"),
        from: Side::Origin,
        round: 1,
        incident: id(),
        checkpoint,
        leader: Leader::new(1, 2, &image).unwrap(),
    };
    (grant, stop, image.reviews)
}

#[test]
fn receipt_is_for_the_peer_only_and_omits_private_and_review_data() {
    let (grant, mut stop, items) = fixture();
    for side in [Side::Origin, Side::Partner] {
        stop.from = side;
        let bytes = encode(&grant, &stop, &KEY).unwrap();
        assert!(bytes.len() <= MAX_RECEIPT);
        assert_eq!(
            decode(&grant, side.peer(), &bytes, &KEY).as_ref(),
            Some(&stop)
        );
        assert!(decode(&grant, side, &bytes, &KEY).is_none());
        assert!(decode(&grant, side.peer(), &bytes, &[8; 32]).is_none());
        let text = std::str::from_utf8(&bytes).unwrap();
        for name in [
            "owner", "thread", "instance", "revision", "body", "items", "commit", "pin",
        ] {
            assert!(!text.contains(&format!("\"{name}\"")));
        }
        assert!(!items.iter().any(|item| text.contains(&item.commit)));
    }
}

#[test]
fn grant_epoch_and_scope_are_bound_and_v1_remains_separate() {
    let (grant, mut stop, _) = fixture();
    let bytes = encode(&grant, &stop, &KEY).unwrap();
    let mut other = grant.clone();
    other.epoch += 1;
    assert!(encode(&other, &stop, &KEY).is_none());
    assert!(decode(&other, Side::Partner, &bytes, &KEY).is_none());
    let mut legacy = grant.clone();
    legacy.version = handoff::VERSION;
    assert!(!legacy.valid());
    legacy.scope = handoff::SCOPE.into();
    assert!(legacy.valid() && !legacy.recovery());
    assert_ne!(legacy.project(), grant.project());
    stop.history = legacy.history();
    assert!(encode(&legacy, &stop, &KEY).is_none());
    assert!(decode(&legacy, Side::Partner, &bytes, &KEY).is_none());
}

#[test]
fn only_the_original_canonical_receipt_describes_the_stopped_round() {
    let (grant, stop, _) = fixture();
    let bytes = encode(&grant, &stop, &KEY).unwrap();
    let rejected = |input: &[u8]| decode(&grant, Side::Partner, input, &KEY).is_none();
    let mut legacy: Receipt = serde_json::from_slice(&bytes).unwrap();
    legacy.version = handoff::VERSION;
    assert!(rejected(&serde_json::to_vec(&legacy).unwrap()));
    let mut padded = bytes.clone();
    padded.push(b'\n');
    assert!(rejected(&padded));
    padded.resize(MAX_RECEIPT + 1, b' ');
    assert!(rejected(&padded));
    for edit in [
        (|s: &mut Stop| s.round += 1) as fn(&mut Stop),
        |s| s.history = sha256_hex(b"another grant"),
        |s| s.previous = sha256_hex(b"another tip"),
        |s| s.leader.paused = !s.leader.paused,
    ] {
        let mut receipt: Receipt = serde_json::from_slice(&bytes).unwrap();
        edit(&mut receipt.stop);
        assert!(receipt.stop.valid());
        assert_ne!(stop.tag(), receipt.stop.tag());
        assert!(rejected(&serde_json::to_vec(&receipt).unwrap()));
    }
}

#[test]
fn checkpoint_must_be_compatible_and_the_final_image_must_match_exactly() {
    let (grant, stop, mut items) = fixture();
    assert!(stop.matches(&items));
    assert!(!stop.matches(&items[..PAGE]));
    items.swap(0, 1);
    assert!(!stop.matches(&items));
    items.swap(0, 1);
    items[0].seen = false;
    assert!(!stop.matches(&items));
    for edit in [
        (|s: &mut Stop| s.round = 0) as fn(&mut Stop),
        |s| s.round = u64::MAX,
        |s| s.checkpoint.primary = "22222222".into(),
        |s| s.leader.primary = "a".repeat(64),
        |s| s.checkpoint.reviews = s.leader.reviews + 1,
        |s| s.leader.permissions += 1,
    ] {
        let mut invalid = stop.clone();
        edit(&mut invalid);
        assert!(encode(&grant, &invalid, &KEY).is_none());
    }
}

#[test]
fn public_reports_bound_each_page_and_the_end_of_the_review_list() {
    let (_, stop, mut items) = fixture();
    let supply = |offset, items| Statement::Recovery {
        report: Box::new(Report::Supply {
            tag: stop.tag(),
            offset,
            items,
        }),
    };
    assert!(!supply(0, items.clone()).valid());
    items.pop();
    assert!(supply(MAX_REVIEWS - PAGE, items.clone()).valid());
    assert!(!supply(MAX_REVIEWS - PAGE + 1, items.clone()).valid());
    items[0].commit = "HEAD".into();
    assert!(!supply(0, items).valid());
    let request = |offset| Report::Request {
        tag: stop.tag(),
        offset,
    };
    assert!(request(MAX_REVIEWS).valid());
    assert!(!request(MAX_REVIEWS + 1).valid());
}

#[test]
fn manual_journal_operations_are_neither_observations_nor_read_queries() {
    let (_, stop, _) = fixture();
    let owner = Owner {
        thread: "a".repeat(64),
        instance: "b".repeat(64),
    };
    let report = Report::Stopped { tag: stop.tag() };
    assert!(report.valid());
    let mut extra = json!(report);
    extra["owner"] = json!(owner);
    assert!(serde_json::from_value::<Report>(extra).is_err());
    for event in [
        Event::Retire {
            stop: Box::new(stop.clone()),
        },
        Event::Take {
            stop: Box::new(stop),
            owner,
        },
    ] {
        let mut report = json!(event);
        assert!(serde_json::from_value::<Report>(report.clone()).is_err());
        report["state"] = report.as_object_mut().unwrap().remove("event").unwrap();
        let wire = json!({"phase":"recovery", "report":report});
        assert!(serde_json::from_value::<Statement>(wire).is_err());
        let change = Change::Recovery {
            event: Box::new(event),
        };
        assert!(!change.background());
        let query = json!({"version":1,"folder":"demo","read":change});
        assert!(serde_json::from_value::<Query>(query).is_err());
    }
}
