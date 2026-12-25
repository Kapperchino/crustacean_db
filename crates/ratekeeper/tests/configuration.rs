use crustacean_ratekeeper::{
    cluster::Row,
    configuration::{BlobGranules, Configuration},
    proxies::{ProxyKnobs, proxy_events},
};
use crustacean_runtime::event::{Event, Reporter, Severity, Value};

fn rows(settings: &[(&str, &str)]) -> Vec<Row> {
    settings
        .iter()
        .map(|(name, value)| Row {
            key: [b"\xff/conf/".as_slice(), name.as_bytes()].concat().into(),
            value: value.as_bytes().to_vec().into(),
        })
        .collect()
}

fn configuration(settings: &[(&str, &str)]) -> Configuration {
    rows(settings).iter().collect()
}

#[test]
fn only_the_relevant_settings_are_read() {
    let found = configuration(&[
        ("blob_granules_enabled", "1"),
        ("excluded/10.0.0.1", ""),
        ("storage_replicas", "3"),
        ("storage_replication_policy", "9"),
    ]);
    assert_eq!(
        found,
        Configuration {
            storage_team_size: 3,
            blob_granules: BlobGranules::Enabled,
        }
    );
}

#[test]
fn a_missing_configuration_spares_every_machine() {
    let missing = configuration(&[]);
    assert_eq!(missing, Configuration::default());
    assert_eq!(missing.spared_machines(1), usize::MAX - 1);
    let triple = configuration(&[("storage_replicas", "3")]);
    assert_eq!(triple.spared_machines(1), 1);
    assert_eq!(triple.spared_machines(5), 2);
}

#[test]
fn numbers_end_at_the_first_other_character() {
    [("12", 12), (" 7x9", 7), ("-1", -1), ("+4", 4), ("many", 0)]
        .into_iter()
        .for_each(|(text, number)| {
            let found = configuration(&[("storage_replicas", text)]);
            assert_eq!(found.storage_team_size, number, "{text}");
        });
}

fn numbers(event: &Event) -> Vec<i64> {
    event
        .details
        .iter()
        .map(|detail| match detail.value {
            Value::Number(number) => number,
            _ => panic!("proxies are counted"),
        })
        .collect()
}

#[test]
fn proxies_are_divided_as_upstream_does() {
    let knobs = ProxyKnobs {
        most_grv: 4,
        commit_share: 3,
    };
    [
        ([None, None, Some("20")], [-1, -1, -1, -1, 20, 16, 4, 20]),
        ([None, None, Some("3")], [-1, -1, -1, -1, 3, 2, 1, 3]),
        ([Some("6"), Some("1"), Some("7")], [6, 6, 1, 1, 7, 6, 1, 7]),
        ([Some("5"), None, Some("7")], [5, 5, -1, -1, 7, 5, 2, 7]),
        ([Some("9"), None, Some("7")], [9, 9, -1, -1, 7, 6, 1, 7]),
        ([None, Some("2"), Some("7")], [-1, -1, 2, 2, 7, 5, 2, 7]),
        ([None, Some("8"), Some("7")], [-1, -1, 8, 8, 7, 1, 6, 7]),
    ]
    .into_iter()
    .for_each(|(values, expected)| {
        let settings: Vec<_> = ["commit_proxies", "grv_proxies", "proxies"]
            .into_iter()
            .zip(values)
            .filter_map(|(name, value)| value.map(|value| (name, value)))
            .collect();
        let events = proxy_events(&rows(&settings), knobs);
        let kinds: Vec<_> = events.iter().map(|event| event.kind).collect();
        assert_eq!(
            kinds,
            [c"OverwriteProxiesCount", c"OverwriteProxiesCountResult"]
        );
        assert!(events.iter().all(|event| {
            event.severity == Severity::Debug && event.reporter == Reporter::Nobody
        }));
        let found: Vec<i64> = events.iter().flat_map(numbers).collect();
        assert_eq!(found, expected, "{settings:?}");
    });
}

#[test]
fn an_unset_count_is_divided_again() {
    let knobs = ProxyKnobs {
        most_grv: 4,
        commit_share: 3,
    };
    let unset = rows(&[("commit_proxies", "-1"), ("proxies", "8")]);
    let found: Vec<_> = proxy_events(&unset, knobs).iter().map(numbers).collect();
    let expected: [&[i64]; 4] = [
        &[-1, -1, -1, -1, 8],
        &[6, 2, 8],
        &[6, -1, 2, -1, 8],
        &[6, 2, 8],
    ];
    assert_eq!(found, expected);
    assert!(proxy_events(&rows(&[("proxies", "1")]), knobs).is_empty());
    assert!(proxy_events(&rows(&[("commit_proxies", "3")]), knobs).is_empty());
}
