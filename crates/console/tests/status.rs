use crustacean_console::status::{
    Detail, Document, Mismatch, Readable, arranged, brief, bytes, report,
};
use crustacean_encryption::json::{Json, Spelling};

struct Case {
    stored: &'static [u8],
    plain: &'static [u8],
    full: &'static [u8],
    brief: &'static [u8],
}

const CASES: [Case; 2] = [
    Case {
        stored: include_bytes!("status/running.json"),
        plain: include_bytes!("status/running-plain.txt"),
        full: include_bytes!("status/running-full.txt"),
        brief: include_bytes!("status/running-brief.txt"),
    },
    Case {
        stored: include_bytes!("status/stuck.json"),
        plain: include_bytes!("status/stuck-plain.txt"),
        full: include_bytes!("status/stuck-full.txt"),
        brief: include_bytes!("status/stuck-brief.txt"),
    },
];

fn document(stored: &[u8]) -> Json {
    arranged(Json::read(stored, Spelling::Bytes).unwrap())
}

#[test]
fn reports_read_as_upstream_writes_them() {
    CASES.iter().for_each(|case| {
        let document = document(case.stored);
        let root = Document::read(&document).unwrap();
        let shown = |detail| {
            let text = report(root, detail, 0.0).unwrap();
            String::from_utf8(bytes(&text)).unwrap()
        };
        let expected = |text| std::str::from_utf8(text).unwrap();
        assert_eq!(shown(Detail::Plain), expected(case.plain));
        assert_eq!(shown(Detail::Full), expected(case.full));
        assert_eq!(brief(root).text, expected(case.brief));
    });
}

#[test]
fn a_part_of_the_wrong_kind_spoils_only_its_section() {
    let document = document(br#"{"cluster": {"configuration": {"logs": "many"}, "data": {}}}"#);
    let text = report(Document::read(&document).unwrap(), Detail::Plain, 0.0).unwrap();
    assert!(text.contains("\nConfiguration:\n  Unable to retrieve configuration status\n"));
    assert!(text.contains("\n  Replication health     - unknown\n"));
}

#[test]
fn a_client_of_the_wrong_kind_is_explained() {
    let document = document(br#"{"client": 5}"#);
    let shown = report(Document::read(&document).unwrap(), Detail::Plain, 0.0);
    let mismatch = Mismatch::Kind {
        wanted: "Object",
        found: "integer",
    };
    assert_eq!(shown, Err(mismatch));
    assert_eq!(
        mismatch.to_string(),
        "get_value< Object > called on integer Value"
    );
}

#[test]
fn a_restore_in_progress_tells_how_long_it_needs() {
    let stored = br#"{"cluster": {
        "configuration": {"blob_granules_enabled": 1},
        "blob_restore": {
            "blob_full_restore_phase": 4,
            "blob_full_restore_phase_progress": 25,
            "blob_full_restore_error": "",
            "blob_full_restore_start_ts": 1000,
            "blob_full_restore_phase_start_ts": 1000
        }
    }}"#;
    let document = document(stored);
    let root = Document::read(&document).unwrap();
    let shown = |now| report(root, Detail::Full, now).unwrap();
    assert!(shown(1600.0).contains("Copying data 25%. Started at "));
    assert!(shown(1600.0).contains(". ETA 30 minutes"));
    assert!(shown(1010.0).contains(". ETA about one minute"));
}
