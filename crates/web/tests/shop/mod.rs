use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_runtime::{
    actor::Actor,
    event::Value,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::TaskId,
    trigger::Trigger,
};
use crustacean_web::{
    blob::{
        address::Signature,
        credentials::Files,
        endpoint::{Store, StoreKnobs, Tally},
        knobs::BlobKnobs,
        pool::Pools,
    },
    connection::{
        Connection, Letter, Network, Note, Pace, PartialContent, Verbosity, WireId, WireKnobs,
    },
    destination::{Destination, Security},
    encoding::checksum,
    faults::CONNECTION_FAILED,
};
use futures::FutureExt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weather {
    Calm,
    Stormy,
}

#[derive(Clone, Debug)]
pub struct Asked {
    pub verb: String,
    pub target: String,
    pub headers: BTreeMap<String, String>,
    pub content: Bytes,
}

#[derive(Default)]
pub struct Shelves {
    pub objects: BTreeMap<String, Bytes>,
    pub asked: Vec<Asked>,
    uploads: BTreeMap<String, BTreeMap<usize, Bytes>>,
}

#[derive(Clone)]
pub struct Shop {
    pub bench: Bench,
    pub dice: Dice,
    pub weather: Weather,
    pub shelves: Rc<RefCell<Shelves>>,
    pub tallies: Rc<RefCell<Vec<Tally>>>,
    pub files: Option<BTreeMap<String, Bytes>>,
    wire: WireKnobs,
    store: StoreKnobs,
    pools: Rc<Pools<Wire>>,
    sent: Rc<Cell<i64>>,
}

pub const DEFAULTS: BlobKnobs = BlobKnobs([
    1,
    10,
    10,
    120,
    10,
    60,
    200,
    200,
    50,
    100,
    200,
    85,
    20_000_000,
    64,
    40,
    20,
    3,
    5,
    1,
    1_048_576,
    0,
    2,
    1_000_000_000,
    1_000_000_000,
    0,
    0,
    60,
    10,
]);

impl Shop {
    pub fn new(seed: u64, weather: Weather) -> Self {
        let dice = Dice::seeded(seed);
        Self {
            bench: Bench::new(dice.clone()),
            wire: WireKnobs {
                read_bytes: 1 + dice.below(300) as usize,
                send_bytes: 1 + dice.below(300) as usize,
                connect_tries: 10,
                verbosity: Verbosity::Silent,
                partial_content: PartialContent::Checked,
                request_id: Bytes::new(),
            },
            store: StoreKnobs {
                defaults: DEFAULTS,
                signature: [Signature::Second, Signature::Fourth][dice.below(2) as usize],
                encryption: String::new(),
                deletions: 3,
            },
            dice,
            weather,
            shelves: Rc::default(),
            tallies: Rc::default(),
            files: None,
            pools: Rc::default(),
            sent: Rc::default(),
        }
    }

    pub fn finish<T: Clone + 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Result<T, Fault> {
        let actor = Actor::launch(work);
        while actor.outcome().is_none() {
            self.bench.run_for(1.0);
        }
        actor.outcome().expect("the work finished")
    }

    fn soon(&self) -> Operation<()> {
        let seconds = self.dice.below(1000) as f64 / 1e5;
        self.bench.pause(seconds, Priority::DEFAULT_DELAY)
    }

    fn strikes(&self) -> bool {
        self.weather == Weather::Stormy && self.dice.one_in(12)
    }

    fn answer(&self, asked: &Asked) -> Vec<u8> {
        self.shelves.borrow_mut().asked.push(asked.clone());
        let excuse = [
            "500 Broken\r\n",
            "503 Busy\r\nRetry-After: 1\r\n",
            "429 Slow down\r\n",
            "502 Bad\r\nConnection: close\r\n",
        ][self.dice.below(4) as usize];
        match self.strikes() {
            true => format!("HTTP/1.1 {excuse}Content-Length: 0\r\n\r\n").into_bytes(),
            false => self.serve(asked),
        }
    }

    fn reply(&self, status: &str, headers: &str, content: &[u8]) -> Vec<u8> {
        let head = format!("HTTP/1.1 {status}\r\n{headers}");
        match self.dice.one_in(3) {
            true => {
                let split = self.dice.below(content.len() as u64 + 1) as usize;
                let chunks: Vec<u8> = [&content[..split], &content[split..]]
                    .into_iter()
                    .filter(|chunk| !chunk.is_empty())
                    .flat_map(|chunk| {
                        [format!("{:x}\r\n", chunk.len()).as_bytes(), chunk, b"\r\n"].concat()
                    })
                    .collect();
                let head = format!("{head}Transfer-Encoding: chunked\r\n\r\n");
                [head.as_bytes(), &chunks, b"0\r\n\r\n"].concat()
            }
            false => {
                let told = match content.is_empty() {
                    true => String::new(),
                    false => {
                        let told = checksum(content);
                        format!("Content-MD5: {}\r\n", String::from_utf8_lossy(&told))
                    }
                };
                let bytes = content.len();
                let head = format!("{head}content-length: {bytes}\r\n{told}\r\n");
                [head.as_bytes(), content].concat()
            }
        }
    }

    fn serve(&self, asked: &Asked) -> Vec<u8> {
        let (path, query) = asked.target.split_once('?').unwrap_or((&asked.target, ""));
        let query: BTreeMap<&str, String> = query
            .split('&')
            .filter_map(|part| part.split_once('='))
            .map(|(name, value)| (name, value.replace("%2F", "/")))
            .collect();
        let name = path.trim_start_matches('/').to_owned();
        let mut shelves = self.shelves.borrow_mut();
        let known = shelves.objects.get(&name).cloned();
        match (asked.verb.as_str(), known) {
            ("HEAD", Some(content)) => {
                let bytes = content.len();
                format!("HTTP/1.1 200 OK\r\nContent-Length: {bytes}\r\n\r\n").into_bytes()
            }
            ("HEAD", None) => b"HTTP/1.1 404 Missing\r\nContent-Length: 0\r\n\r\n".to_vec(),
            ("GET", _) if query.contains_key("max-keys") => {
                drop(shelves);
                self.reply("200 OK", "", self.listing(&name, &query).as_bytes())
            }
            ("GET", Some(content)) => {
                let (first, last) = asked.headers["range"]
                    .strip_prefix("bytes=")
                    .and_then(|range| range.split_once('-'))
                    .expect("a read has a range");
                let first: usize = first.parse().expect("a number");
                let last: usize = last.parse().expect("a number");
                let end = content.len().min(last + 1);
                self.reply("206 Partial", "", &content[first.min(end)..end])
            }
            ("DELETE", known) => {
                shelves.objects.remove(&name);
                let status = known.map_or("404 Missing", |_| "204 Gone");
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").into_bytes()
            }
            ("POST", _) if query.contains_key("uploads") => {
                let id = format!("upload{}", shelves.uploads.len());
                shelves.uploads.insert(id.clone(), BTreeMap::new());
                let result = format!(
                    "<?xml version=\"1.0\"?><InitiateMultipartUploadResult>\
                     <UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                );
                self.reply("200 OK", "", result.as_bytes())
            }
            ("PUT", _) if query.contains_key("partNumber") => {
                let number: usize = query["partNumber"].parse().expect("a number");
                let upload = shelves.uploads.get_mut(&query["uploadId"]);
                upload
                    .expect("the upload was begun")
                    .insert(number, asked.content.clone());
                self.reply("200 OK", &format!("ETag: tag{number}\r\n"), b"")
            }
            ("POST", _) => {
                let parts = shelves.uploads[&query["uploadId"]].clone();
                let manifest = String::from_utf8_lossy(&asked.content).into_owned();
                let is_complete = parts
                    .keys()
                    .all(|number| manifest.contains(&format!("<ETag>tag{number}</ETag>")));
                assert!(is_complete, "{manifest}");
                let whole: Vec<u8> = parts.into_values().flatten().collect();
                shelves.objects.insert(name, whole.into());
                self.reply("200 OK", "", b"<Done/>")
            }
            ("PUT", _) if !name.contains('/') => self.reply("200 OK", "", b""),
            ("PUT", _) => {
                assert_eq!(
                    asked.headers.get("content-md5").map(String::as_str),
                    std::str::from_utf8(&checksum(&asked.content)).ok()
                );
                shelves.objects.insert(name, asked.content.clone());
                self.reply("200 OK", "", b"")
            }
            _ => b"HTTP/1.1 404 Missing\r\nContent-Length: 0\r\n\r\n".to_vec(),
        }
    }

    fn listing(&self, bucket: &str, query: &BTreeMap<&str, String>) -> String {
        let shelves = self.shelves.borrow();
        let root = bucket.trim_end_matches('/');
        let prefix = &query["prefix"];
        let marker = &query["marker"];
        let mut entries: Vec<(String, Option<usize>)> = shelves
            .objects
            .iter()
            .filter_map(|(name, content)| {
                let name = name.strip_prefix(root)?.strip_prefix('/')?;
                let rest = name.strip_prefix(prefix.as_str())?;
                match (query.contains_key("delimiter"), rest.split_once('/')) {
                    (true, Some((folder, _))) => Some((format!("{prefix}{folder}/"), None)),
                    _ => Some((name.to_owned(), Some(content.len()))),
                }
            })
            .filter(|(name, _)| name > marker && !(marker.ends_with('/') && name == marker))
            .collect();
        entries.dedup();
        let is_truncated = entries.len() > 3;
        entries.truncate(3);
        let entries: String = entries
            .into_iter()
            .map(|(name, bytes)| match bytes {
                Some(bytes) => {
                    format!("<Contents><Key>{name}</Key><Size>{bytes}</Size></Contents>\n")
                }
                None => format!("<CommonPrefixes><Prefix>{name}</Prefix></CommonPrefixes>\n"),
            })
            .collect();
        format!(
            "<ListBucketResult>\n<IsTruncated>{is_truncated}</IsTruncated>\n{entries}\
             </ListBucketResult>"
        )
    }
}

pub struct Margin;

impl Note for Margin {
    fn write(&mut self, _name: &'static CStr, _value: Value) {}

    fn blame(&mut self, _fault: Fault) {}
}

struct Sides {
    outgoing: Vec<u8>,
    incoming: VecDeque<u8>,
    is_open: bool,
}

#[derive(Clone)]
pub struct Wire {
    shop: Shop,
    sides: Rc<RefCell<Sides>>,
    changed: Rc<Trigger>,
}

pub struct Envelope {
    text: RefCell<VecDeque<u8>>,
}

impl Letter for Envelope {
    fn is_sent(&self) -> bool {
        self.text.borrow().is_empty()
    }
}

impl Wire {
    fn arrived(&self) -> Option<Asked> {
        let mut sides = self.sides.borrow_mut();
        let text = &sides.outgoing;
        let split = text.windows(4).position(|end| end == b"\r\n\r\n")?;
        let head = String::from_utf8_lossy(&text[..split]).into_owned();
        let mut lines = head.split("\r\n");
        let mut first = lines.next()?.split(' ').map(str::to_owned);
        let headers: BTreeMap<String, String> = lines
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_lowercase(), value.to_owned()))
            .collect();
        let bytes: usize = headers["content-length"].parse().ok()?;
        let end = split + 4 + bytes;
        (text.len() >= end).then_some(())?;
        let content = text[split + 4..end].to_vec();
        sides.outgoing.drain(..end);
        Some(Asked {
            verb: first.next()?,
            target: first.next()?,
            headers,
            content: content.into(),
        })
    }

    fn hang_up(&self) {
        self.sides.borrow_mut().is_open = false;
        self.changed.fire();
    }

    fn respond(&self) {
        let asked = self.arrived();
        asked.into_iter().for_each(|asked| {
            let wire = self.clone();
            let pause = self.shop.soon();
            TaskId::spawn(
                async move {
                    pause.await?;
                    match wire.shop.strikes() {
                        true => wire.hang_up(),
                        false => {
                            let answer = wire.shop.answer(&asked);
                            wire.sides.borrow_mut().incoming.extend(answer);
                            wire.changed.fire();
                        }
                    }
                    Ok(())
                },
                |_| {},
            );
        });
    }
}

impl Connection for Wire {
    type Letter = Envelope;

    fn id(&self) -> WireId {
        WireId([1, 2])
    }

    fn peer(&self) -> String {
        "127.0.0.1:9000".into()
    }

    fn read(&self, limit: usize) -> Result<Bytes, Fault> {
        let mut sides = self.sides.borrow_mut();
        let available = sides.incoming.len().min(limit);
        match (available, sides.is_open) {
            (0, false) => Err(CONNECTION_FAILED),
            (0, true) => Ok(Bytes::new()),
            (available, _) => {
                let taken = 1 + self.shop.dice.below(available as u64) as usize;
                Ok(sides.incoming.drain(..taken).collect())
            }
        }
    }

    fn readable(&self) -> Operation<()> {
        self.changed.next().boxed_local()
    }

    fn write(&self, header: &Bytes, content: &Bytes) -> Envelope {
        Envelope {
            text: RefCell::new(header.iter().chain(content).copied().collect()),
        }
    }

    fn send(&self, letter: &Envelope, limit: usize) -> Result<usize, Fault> {
        let is_open = self.sides.borrow().is_open;
        is_open.then_some(()).ok_or(CONNECTION_FAILED)?;
        let mut text = letter.text.borrow_mut();
        let sent = text.len().min(limit);
        self.sides.borrow_mut().outgoing.extend(text.drain(..sent));
        self.respond();
        Ok(sent)
    }

    fn writable(&self) -> Operation<()> {
        self.shop.soon()
    }

    fn greet(&self) -> Operation<()> {
        self.shop.soon()
    }

    fn close(&self) {
        self.hang_up();
    }
}

#[derive(Clone)]
pub struct Drawer {
    host: Bench,
    contents: BTreeMap<String, Bytes>,
}

impl Files for Drawer {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn paths(&self) -> Vec<String> {
        self.contents.keys().cloned().collect()
    }

    fn read(&self, path: &str) -> Operation<Bytes> {
        let contents = self.contents[path].clone();
        let outcome = match contents.is_empty() {
            true => Err(Fault::MISSING),
            false => Ok(contents),
        };
        async move { outcome }.boxed_local()
    }
}

impl Network for Shop {
    type Host = Bench;
    type Connection = Wire;
    type Address = ();
    type Note = Margin;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn knobs(&self) -> &WireKnobs {
        &self.wire
    }

    fn pace(&self) -> Pace {
        Pace::Usual
    }

    fn unique_id(&self) -> String {
        "0123456789abcdef0123456789abcdef".into()
    }

    fn begin_note(&self, _kind: &'static CStr) -> Margin {
        Margin
    }

    fn connect(&self, _to: &Destination, _security: Security) -> Operation<Wire> {
        let (shop, pause) = (self.clone(), self.soon());
        async move {
            pause.await?;
            let is_down = shop.strikes();
            (!is_down).then_some(()).ok_or(CONNECTION_FAILED)?;
            Ok(Wire {
                shop,
                sides: Rc::new(RefCell::new(Sides {
                    outgoing: Vec::new(),
                    incoming: VecDeque::new(),
                    is_open: true,
                })),
                changed: Rc::default(),
            })
        }
        .boxed_local()
    }

    fn resolve(&self, _destination: &Destination) -> Operation<Vec<()>> {
        async { Ok(vec![()]) }.boxed_local()
    }

    fn secure(&self, tunnel: Wire, _address: ()) -> Operation<Wire> {
        async { Ok(tunnel) }.boxed_local()
    }
}

impl Store for Shop {
    type Files = Drawer;

    fn store_knobs(&self) -> &StoreKnobs {
        &self.store
    }

    fn credential_files(&self) -> Option<Drawer> {
        self.files.clone().map(|contents| Drawer {
            host: self.bench.clone(),
            contents,
        })
    }

    fn pools(&self) -> Rc<Pools<Wire>> {
        self.pools.clone()
    }

    fn sent(&self) -> Rc<Cell<i64>> {
        self.sent.clone()
    }

    fn count(&self, tally: Tally) {
        self.tallies.borrow_mut().push(tally);
    }

    fn measure(&self, seconds: f64) {
        assert!(seconds >= 0.0);
    }
}
