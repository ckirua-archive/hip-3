use hip3_feed::{parse_hip3_meta, MetadataError};
use serde_json::{json, Value};

fn metadata_with_coins(coins: &[&str]) -> Value {
    json!([
        {
            "universe": coins.iter().map(|coin| json!({ "name": coin, "szDecimals": 2 })).collect::<Vec<_>>()
        },
        coins.iter().map(|_| json!({})).collect::<Vec<_>>()
    ])
}

#[test]
fn bare_coin_is_canonicalized_without_a_qualification() {
    let symbols = parse_hip3_meta(&metadata_with_coins(&["BASED"]), "hyna", 7).unwrap();

    assert_eq!(symbols[0].key.dex, "hyna");
    assert_eq!(symbols[0].key.coin, "BASED");
    assert_eq!(symbols[0].key.canonical_name(), "hyna:BASED");
}

#[test]
fn matching_dex_qualification_is_stripped() {
    let symbols = parse_hip3_meta(&metadata_with_coins(&["hyna:BASED"]), "hyna", 7).unwrap();

    assert_eq!(symbols[0].key.coin, "BASED");
    assert_eq!(symbols[0].key.canonical_name(), "hyna:BASED");
}

#[test]
fn mismatched_dex_qualification_is_rejected() {
    let error = parse_hip3_meta(&metadata_with_coins(&["other:BASED"]), "hyna", 7).unwrap_err();

    assert!(matches!(error, MetadataError::Malformed(message) if message.contains("expected \"hyna\"")));
}

#[test]
fn malformed_qualified_coin_names_are_rejected() {
    for coin in [":BASED", "hyna:", "hyna:BASED:EXTRA"] {
        let error = parse_hip3_meta(&metadata_with_coins(&[coin]), "hyna", 7).unwrap_err();
        assert!(matches!(error, MetadataError::Malformed(_)), "{coin}: {error}");
    }
}

#[test]
fn normalization_keeps_duplicate_detection_effective() {
    let error = parse_hip3_meta(&metadata_with_coins(&["BASED", "hyna:BASED"]), "hyna", 7).unwrap_err();

    assert!(matches!(error, MetadataError::Malformed(message) if message.contains("duplicate HIP-3 market identity hyna:BASED")));
}
