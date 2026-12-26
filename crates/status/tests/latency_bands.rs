use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_status::latency_bands::LatencyBands;

type Parsed = Result<Option<LatencyBands>, Fault>;

fn parsed(configuration: &str) -> (Parsed, Vec<String>) {
    let bench = Bench::new(Dice::seeded(1));
    let parsed = LatencyBands::parsed(&bench, configuration.as_bytes());
    let events = bench.events();
    let kinds = events.iter().map(|event| event.kind.to_str().unwrap());
    (parsed, kinds.map(str::to_owned).collect())
}

#[test]
fn every_setting_is_read() {
    let configuration = r#"{
        "commit": {"max_commit_bytes": 7, "bands": []},
        "read": {"bands": [3], "max_read_bytes": 4294967297, "max_key_selector_offset": 9},
        "get_read_version": {"bands": [0.5, 0.25, 1]}
    }"#;
    let expected = LatencyBands {
        grv: vec![0.5, 0.25, 1.0],
        read: vec![3.0],
        commit: Vec::new(),
        most_read_bytes: Some(1),
        most_selector_offset: Some(9),
        most_commit_bytes: Some(7),
    };
    assert_eq!(parsed(configuration), (Ok(Some(expected)), Vec::new()));
}

#[test]
fn nothing_is_required() {
    assert_eq!(parsed(""), (Ok(None), Vec::new()));
    let empty = Ok(Some(LatencyBands::default()));
    assert_eq!(parsed("{}"), (empty, Vec::new()));
}

#[test]
fn bad_settings_are_reported() {
    let invalid = "InvalidLatencyBandConfiguration".to_owned();
    assert_eq!(parsed("{"), (Ok(None), vec![invalid.clone()]));
    let mismatches = [
        r#"{"other": 1}"#,
        r#"{"read": 1}"#,
        r#"{"read": {"bands": ["a"]}}"#,
    ];
    mismatches.into_iter().for_each(|configuration| {
        let kinds = vec!["SchemaMismatch".to_owned(), invalid.clone()];
        assert_eq!(parsed(configuration), (Ok(None), kinds));
    });
}

#[test]
fn wrong_shapes_fail() {
    let failure = Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR));
    ["[]", "1", r#"{"read": {"max_read_bytes": 1.5}}"#]
        .into_iter()
        .for_each(|configuration| assert_eq!(parsed(configuration).0, failure));
}
