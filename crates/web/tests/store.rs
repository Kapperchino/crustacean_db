mod shop;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_runtime::fault::Fault;
use crustacean_web::{
    blob::{
        address::{Address, Reading, Signature},
        bucket::{Bucket, Presence},
        endpoint::{Endpoint, Tally},
        knobs::Knob,
        listing::Depth,
        upload::Upload,
    },
    faults::{CREDENTIALS_MISSING, OUT_OF_SEQUENCE, REQUEST_FAILED},
};
use shop::{DEFAULTS, Shop, Weather};

const URL: &str =
    "blobstore://key:secret:token@127.0.0.1:9000/name?bucket=b&region=r&sc=0&rt=40&ct=40";

fn bucket(shop: &Shop, url: &str) -> Bucket<Shop> {
    let reading = Reading {
        proxy: None,
        defaults: DEFAULTS,
        signature: Signature::Fourth,
    };
    let located = Address::parse(url, reading).expect("the url is well formed");
    Bucket {
        endpoint: Rc::new(Endpoint::open(shop.clone(), located.address)),
        name: located.parameters["bucket"].clone(),
    }
}

fn content(shop: &Shop, longest: u64) -> Bytes {
    (0..shop.dice.below(longest))
        .map(|_| shop.dice.roll() as u8)
        .collect()
}

#[test]
fn whatever_is_uploaded_is_read_back() {
    (1..=300).for_each(|seed| {
        let shop = Shop::new(seed, Weather::Stormy);
        let bucket = bucket(&shop, URL);
        let whole = content(&shop, 700);
        let (writer, contents, dice) = (bucket.clone(), whole.clone(), shop.dice.clone());
        let written = shop.finish(async move {
            let upload = Rc::new(Upload::start(writer, "data/file one".into()));
            let mut rest = contents;
            while !rest.is_empty() {
                let piece = rest.split_to((1 + dice.below(150) as usize).min(rest.len()));
                upload.accept(upload.bytes(), piece.len())?;
                upload.clone().write(piece).await?;
            }
            upload.finish().await?;
            assert_eq!(upload.accept(upload.bytes(), 1), Err(OUT_OF_SEQUENCE));
            Ok(())
        });
        assert_eq!(written, Ok(()), "seed {seed}");
        let stored = shop.shelves.borrow().objects["b/data/file%20one"].clone();
        assert_eq!(stored, whole, "seed {seed}");
        let reader = bucket.clone();
        let middle = whole.len() as i64 / 2;
        let read = shop.finish(async move {
            let object = "data/file%20one";
            let bytes = reader.bytes_of("data/file one").await?;
            let first = reader.read("data/file one", 0, middle).await?;
            let second = reader.read("data/file one", middle, bytes + 5).await?;
            assert_eq!(reader.presence_of(object).await?, Presence::Missing);
            Ok([first, second].concat())
        });
        assert_eq!(read.map(Bytes::from), Ok(whole), "seed {seed}");
    });
}

#[test]
fn listings_cross_pages_and_folders_and_deletions_follow_them() {
    (1..=300).for_each(|seed| {
        let shop = Shop::new(seed, Weather::Stormy);
        let bucket = bucket(&shop, URL);
        let names: Vec<String> = (0..shop.dice.below(40))
            .map(|_| {
                let folders = ["x/", "x/y/", "z/", ""][shop.dice.below(4) as usize];
                format!("data/n/{folders}{}", shop.dice.below(50))
            })
            .collect();
        let objects: BTreeMap<String, Bytes> = names
            .iter()
            .map(|name| (name.clone(), content(&shop, 20)))
            .collect();
        shop.shelves.borrow_mut().objects = objects
            .iter()
            .map(|(name, content)| (format!("b/{name}"), content.clone()))
            .chain([("b/other".into(), Bytes::new())])
            .collect();
        let lister = bucket.clone();
        let listed = shop.finish(async move {
            let every = lister
                .list("data/n/", Depth::Every, Rc::new(|_| true))
                .await?;
            let some = Rc::new(|folder: &str| !folder.contains("x/y"));
            Ok((every, lister.list("data/n/", Depth::Every, some).await?))
        });
        let (every, some) = listed.expect("the listing arrives");
        let every: BTreeMap<String, i64> = every
            .into_iter()
            .map(|object| (object.name, object.bytes))
            .collect();
        let expected: BTreeMap<String, i64> = objects
            .iter()
            .map(|(name, content)| (name.clone(), content.len() as i64))
            .collect();
        assert_eq!(every, expected, "seed {seed}");
        let shallow = objects.keys().filter(|name| !name.contains("x/y"));
        assert_eq!(some.len(), shallow.count(), "seed {seed}");
        let deleted = Rc::new(RefCell::new(0));
        let count = deleted.clone();
        let erased = shop.finish(async move {
            bucket
                .delete_all("data/n/", move |_| *count.borrow_mut() += 1)
                .await
        });
        assert_eq!(erased, Ok(()), "seed {seed}");
        assert_eq!(*deleted.borrow(), objects.len());
        let left: Vec<String> = shop.shelves.borrow().objects.keys().cloned().collect();
        assert_eq!(left, ["b/other"]);
    });
}

#[test]
fn requests_carry_the_endpoints_headers() {
    let shop = Shop::new(1, Weather::Calm);
    let url = format!("{URL}&header=X-Extra:one&header=x-extra:two");
    let bucket = bucket(&shop, &url);
    let probed = shop.finish(async move { bucket.create().await });
    assert_eq!(probed, Ok(()));
    let asked = shop.shelves.borrow().asked.clone();
    let verbs: Vec<&str> = asked.iter().map(|asked| asked.verb.as_str()).collect();
    assert_eq!(verbs, ["HEAD", "PUT"]);
    assert!(asked.iter().all(|asked| {
        asked.target == "/b"
            && asked.headers["host"] == "127.0.0.1"
            && asked.headers["accept"] == "application/xml"
            && asked.headers["x-extra"] == "one,two"
            && asked.headers["x-amz-security-token"] == "token"
    }));
    let body = String::from_utf8_lossy(&asked[1].content).into_owned();
    assert!(body.contains("<LocationConstraint>r</LocationConstraint>"));
    let tallies = shop.tallies.borrow();
    let reused = tallies.iter().filter(|tally| **tally == Tally::Reused);
    assert_eq!(reused.count(), 1);
}

#[test]
fn refusals_are_not_repeated() {
    let shop = Shop::new(1, Weather::Calm);
    let bucket = bucket(&shop, URL);
    let read = shop.finish(async move { bucket.read("none", 0, 5).await });
    assert_eq!(read, Err(Fault::MISSING));
    assert_eq!(shop.shelves.borrow().asked.len(), 1);
}

#[test]
fn credentials_are_looked_up_in_files() {
    let accounts = |text: &'static str| {
        let files = BTreeMap::from([
            ("damaged".to_owned(), Bytes::from_static(b"{")),
            ("known".to_owned(), Bytes::from_static(text.as_bytes())),
        ]);
        let mut shop = Shop::new(3, Weather::Calm);
        shop.files = Some(files);
        let bucket = bucket(&shop, "blobstore://key@127.0.0.1/n?bucket=b&region=r&ct=1");
        let probed = shop.finish(async move { bucket.presence().await });
        let asked = shop.shelves.borrow().asked.clone();
        (probed, asked)
    };
    let (found, asked) = accounts(r#"{"accounts":{"key@127.0.0.1":{"secret":"s3","token":"t"}}}"#);
    assert_eq!(found, Ok(Presence::Missing));
    assert_eq!(asked[0].headers["x-amz-security-token"], "t");
    let (missing, asked) = accounts(r#"{"accounts":{}}"#);
    assert_eq!(missing, Err(REQUEST_FAILED));
    assert!(asked.is_empty());
    assert_ne!(CREDENTIALS_MISSING, REQUEST_FAILED);
}

#[test]
fn urls_keep_what_differs_from_the_defaults() {
    let reading = Reading {
        proxy: Some("http://proxy:80"),
        defaults: DEFAULTS,
        signature: Signature::Fourth,
    };
    let url = "blobstore://k:s@s3.us-west-2.amazonaws.com:443/a/b?bucket=c&rto=7&cu=40&header=h:v";
    let located = Address::parse(url, reading).expect("the url is well formed");
    let address = &located.address;
    assert_eq!(
        (address.region.as_str(), located.resource.as_str()),
        ("us-west-2", "a/b")
    );
    assert_eq!(
        address.proxy.as_ref().expect("a proxy").to_string(),
        "proxy:80"
    );
    assert_eq!(address.knobs[Knob::RequestTimeoutMin], 7);
    assert_eq!(
        address.url_of("x", "bucket=c", &DEFAULTS),
        "blobstore://k:s:s@s3.us-west-2.amazonaws.com:443/x?bucket=c&rto=7&header=h:v"
    );
    let refused = |url: &str| Address::parse(url, reading).expect_err("it is refused");
    assert_eq!(refused("file://a"), "Invalid blobstore URL prefix 'file'");
    assert_eq!(refused("blobstore://:1/a"), "host cannot be empty");
    assert_eq!(
        refused("blobstore://s3.r.x/a?sc=x"),
        "x is not a valid value for sc"
    );
    assert!(refused("blobstore://h/a").starts_with("Failed to get region"));
    assert!(refused("blobstore://s3.r.x/a?header=b").starts_with("'b' is not a valid value"));
}
