mod bench;

use std::{cell::RefCell, rc::Rc};

use bench::{Bench, Dice};
use crustacean_backup::{
    actor::Actor,
    container::place::{Place, RelativePaths, Shelfmark, Threshold, joined, list_places, locate},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_web::blob::{
    address::{Reading, Signature},
    knobs::BlobKnobs,
};

const INVALID: Fault = Fault::genuine(ErrorCode(2314));

#[derive(Clone)]
struct Door {
    bench: Bench,
    relative: RelativePaths,
    refusal: Rc<RefCell<String>>,
}

impl Threshold for Door {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn relative_paths(&self) -> RelativePaths {
        self.relative
    }

    fn absolute(&self, path: &str) -> Result<String, Fault> {
        match path.starts_with('/') {
            true => Ok(path.into()),
            false => Ok(joined("/here", path)),
        }
    }

    fn folders(&self, path: &str) -> Vec<String> {
        assert_eq!(path, "/backups");
        [".", "..", "one", "two"].map(String::from).into()
    }

    fn agent_proxy(&self) -> Option<String> {
        Some("agent:1".into())
    }

    fn reading<'a>(&self, proxy: Option<&'a str>) -> Reading<'a> {
        Reading {
            proxy,
            defaults: BlobKnobs([1; 28]),
            signature: Signature::Fourth,
        }
    }

    fn refusal(&self) -> String {
        self.refusal.borrow().clone()
    }

    fn refuse(&self, explanation: &str) {
        self.refusal.replace(explanation.into());
    }
}

fn door(relative: RelativePaths) -> Door {
    let bench = Bench::new(&Dice::seeded(1));
    bench.leave_simulation();
    Door {
        bench,
        relative,
        refusal: Rc::default(),
    }
}

fn shelfmark(place: Place) -> Shelfmark {
    match place {
        Place::Store(shelfmark) => *shelfmark,
        Place::Folder(path) => panic!("{path} is a folder"),
    }
}

#[test]
fn folders_are_absolute_and_lose_their_last_slashes() {
    let strict = door(RelativePaths::Refused);
    let folder = |path: &str| Ok(Place::Folder(path.into()));
    assert_eq!(locate(&strict, "file:///a/b//", None), folder("/a/b"));
    assert_eq!(locate(&strict, "file://a/b", None), Err(INVALID));
    let expected = "Backup path 'a/b' must be the absolute path '/here/a/b'";
    assert_eq!(strict.refusal(), expected);
    let kinds = [c"BackupContainerLocalDirectory", c"BackupContainer"];
    kinds
        .iter()
        .for_each(|kind| assert_eq!(strict.bench.events(kind).len(), 1));
    let lenient = door(RelativePaths::Allowed);
    assert_eq!(locate(&lenient, "file://a/b", None), folder("/here/a/b"));
}

#[test]
fn stores_need_a_plain_name_and_know_only_the_bucket() {
    let door = door(RelativePaths::Refused);
    let url = "blobstore://k:s@s3.r.example.com/dir/name?bucket=b";
    let found = shelfmark(locate(&door, url, None).expect("it is well formed"));
    assert_eq!(
        (found.bucket.as_str(), found.name.as_str()),
        ("b", "dir/name")
    );
    let proxy = found.address.proxy.expect("the agent has a proxy");
    assert_eq!(proxy.to_string(), "agent:1");
    let unnamed = "blobstore://k:s@s3.r.example.com/name";
    let given = shelfmark(locate(&door, unnamed, Some("own:2")).expect("it is well formed"));
    assert_eq!(given.bucket, "FDB_BACKUPS_V2");
    assert_eq!(given.address.proxy.expect("a proxy").to_string(), "own:2");
    [
        ("blobstore://k:s@s3.r.example.com/", ""),
        ("blobstore://k:s@s3.r.example.com/a,b", ""),
        (
            "blobstore://k:s@s3.r.example.com/n?huh=1",
            "Unknown URL parameter: 'huh'",
        ),
        ("blobstore://k:s@/n", "host cannot be empty"),
        ("ftp://a/b/c", "invalid URL prefix"),
    ]
    .into_iter()
    .for_each(|(url, refusal)| {
        door.refuse("");
        assert_eq!(locate(&door, url, None), Err(INVALID), "{url}");
        assert_eq!(door.refusal(), refusal, "{url}");
    });
}

#[test]
fn listings_name_every_folder_or_ask_the_store() {
    let list = |url: &'static str| {
        let door = door(RelativePaths::Refused);
        let bench = door.bench.clone();
        let listing = Actor::launch(async move {
            let stored = async |shelfmark: Shelfmark| Ok(vec![shelfmark.bucket]);
            list_places(&door, url, None, stored).await
        });
        bench.finish(&listing)
    };
    let folders = ["file:///backups/one", "file:///backups/two"].map(String::from);
    assert_eq!(list("file:///backups/"), Ok(folders.into()));
    assert_eq!(list("blobstore://s3.r.x/?bucket=b"), Ok(vec!["b".into()]));
    assert_eq!(list("blobstore://s3.r.x/name?bucket=b"), Err(INVALID));
    assert_eq!(list("file://backups"), Err(Fault::IO));
}
