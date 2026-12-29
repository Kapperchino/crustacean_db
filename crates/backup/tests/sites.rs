mod bench;

use bytes::Bytes;
use crustacean_backup::replica::sites::Sites;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::fault::Fault;

use bench::{Bench, Dice, shown};

const FAILED: Fault = Fault::genuine(ErrorCode(2300));

struct Site<'a> {
    locked: &'a str,
    layer: &'a str,
    stream: &'a str,
    agents: &'a str,
}

const SOURCE: Site<'static> = Site {
    locked: "false",
    layer: "dr_backup",
    stream: "7a",
    agents: r#""dr_backup_dest":{"instances":{"one":1,"two":2}}"#,
};
const COPY: Site<'static> = Site {
    locked: "true",
    layer: "dr_backup_dest",
    stream: "7a",
    agents: r#""dr_backup":{"instances":{"two":2,"three":3}}"#,
};

fn status(site: &Site) -> Json {
    let Site {
        locked,
        layer,
        stream,
        agents,
    } = site;
    let tags = format!(r#""tags":{{"nightly":{{"mutation_stream_id":"{stream}"}}}}"#);
    let layers = match agents.strip_prefix(&format!(r#""{layer}":{{"#)) {
        Some(rest) => format!(r#""{layer}":{{{tags},{rest}"#),
        None => format!(r#""{layer}":{{{tags}}},{agents}"#),
    };
    read(&format!(
        r#"{{"cluster":{{"database_lock_state":{{"locked":{locked}}},"layers":{{{layers}}}}}}}"#
    ))
}

fn read(text: &str) -> Json {
    Json::read(text.as_bytes(), Spelling::Bytes).expect("a readable document")
}

fn compared(source: &Json, copy: &Json) -> (Result<(), Fault>, Vec<(String, Vec<String>)>) {
    let bench = Bench::new(&Dice::seeded(1));
    let sites = Sites {
        host: &bench,
        source,
        copy,
        tag: &Bytes::from_static(b"nightly"),
    };
    let outcome = sites.compare();
    let events = bench.everything();
    let events = events
        .iter()
        .map(|event| (event.kind.to_string_lossy().into_owned(), shown(event)))
        .collect();
    (outcome, events)
}

#[test]
fn matching_sites_may_switch() {
    assert_eq!(
        compared(&status(&SOURCE), &status(&COPY)),
        (Ok(()), Vec::new())
    );
}

#[test]
fn a_locked_source_and_an_unlocked_copy_are_refused() {
    let locked = status(&Site {
        locked: "true",
        ..SOURCE
    });
    let unlocked = status(&Site {
        locked: "false",
        ..COPY
    });
    let (outcome, events) = compared(&locked, &status(&COPY));
    assert_eq!(
        (outcome, events[0].0.as_str()),
        (Err(FAILED), "DBA_AtomicSwitchOverSrcLocked")
    );
    let (outcome, events) = compared(&status(&SOURCE), &unlocked);
    assert_eq!(
        (outcome, events[0].0.as_str()),
        (Err(FAILED), "DBA_AtomicSwitchOverDestUnlocked")
    );
}

#[test]
fn another_stream_is_refused() {
    let copy = status(&Site {
        stream: "8b",
        ..COPY
    });
    let (outcome, events) = compared(&status(&SOURCE), &copy);
    assert_eq!(outcome, Err(FAILED));
    assert_eq!(
        events,
        [
            (
                "DBA_TagNotPresentInStatus".to_string(),
                vec![
                    "Tag=nightly".to_string(),
                    "Context=dr_back_dest".to_string()
                ]
            ),
            (
                "DBA_AtomicSwitchOverMutationIdMismatch".to_string(),
                vec!["SourceMutationId=7a".to_string()]
            ),
        ]
    );
}

#[test]
fn sites_without_a_shared_agent_are_refused() {
    let copy = status(&Site {
        agents: r#""dr_backup":{"instances":{"three":3}}"#,
        ..COPY
    });
    let (outcome, events) = compared(&status(&SOURCE), &copy);
    assert_eq!(outcome, Err(FAILED));
    assert_eq!(events[0].0, "DBA_SwitchOverPossibleDRAgentsIncorrectSetup");
}

#[test]
fn an_unreadable_status_names_what_is_wrong() {
    let cases = [
        ("{}", "Error=JSON path doesn\\'t exist"),
        (
            r#"{"cluster":3}"#,
            "Error=get_value< Object > called on integer Value",
        ),
        (
            r#"{"cluster":{"database_lock_state":{"locked":"no"}}}"#,
            "Error=get_value< boolean > called on string Value",
        ),
    ];
    for (document, message) in cases {
        let (outcome, events) = compared(&read(document), &status(&COPY));
        assert_eq!(outcome, Err(FAILED));
        let expected = (
            "DBA_GetLockedStatusFail".to_string(),
            vec![message.to_string()],
        );
        assert_eq!(events, [expected]);
    }
}
