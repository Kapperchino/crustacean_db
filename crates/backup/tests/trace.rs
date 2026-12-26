use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    restore::{
        asset::{Asset, Rebasing},
        parsing::{Container, File, Source},
        plan::{BackupFile, Contents},
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::event::Value;

#[test]
fn changes_are_escaped_once_as_details_and_twice_as_texts() {
    let change = Change {
        kind: Kind::SET,
        first: Bytes::from_static(b"a\x00\\"),
        second: Bytes::from_static(b"\xff"),
    };
    let text = change.to_string();
    assert_eq!(text, "code: SetValue param1: a\\x00\\\\ param2: \\xff");
    let raw: Value = (&change).into();
    let expected = b"code: SetValue param1: a\x00\\ param2: \xff";
    assert_eq!(raw, Value::Text(Bytes::from_static(expected)));
}

fn asset() -> Asset {
    let [begin, end] = [b"a".as_slice(), b"\xff"].map(Bytes::from_static);
    Asset {
        id: Uid([1, 2]),
        begin: Version(5),
        end: Version(9),
        range: KeyRange::new(begin, end).expect("the keys are in order"),
        file: 3,
        partition: -1,
        name: Bytes::from_static(b"logs/7"),
        offset: 0,
        length: 64,
        rebasing: Rebasing::default(),
        batch: 2,
    }
}

#[test]
fn a_loading_file_reads_as_upstream_prints_it() {
    let file = File {
        source: Source::Log,
        block_bytes: 1_048_576,
        container: Container {
            url: Bytes::from_static(b"backup-url"),
            proxy: Bytes::new(),
        },
        asset: asset(),
    };
    let expected = "isRangeFile:0 url:backup-url proxy: rangeVersion:-1 blockSize:1048576 \
                    RestoreAsset:UID:00000000000000010000000000000002 begin:5 end:9 \
                    range:{ begin=a  end=\\xff } filename:logs/7 fileIndex:3 partitionId:-1 \
                    offset:0 len:64 addPrefix: removePrefix: BatchIndex:2";
    assert_eq!(file.describe(), expected);
}

#[test]
fn listed_files_read_as_upstream_prints_them() {
    let listing = |contents, partition| {
        let file = BackupFile {
            contents,
            name: "one".to_string(),
            version: Version(4),
            begin: Version(4),
            end: Version(8),
            block_bytes: 16,
            bytes: 32,
            index: 0,
            partition,
        };
        file.listing()
    };
    let rows = "version:4 blockSize:16 fileName:one fileSize:32";
    assert_eq!(listing(Contents::Rows, -1), rows);
    let log = "beginVersion:4 endVersion:8 blockSize:16 filename:one fileSize:32 tagId: ";
    assert_eq!(listing(Contents::Log, 5), format!("{log}5"));
    assert_eq!(listing(Contents::Log, -1), format!("{log}(None)"));
}
