use std::{ffi::c_void, ops::Deref};

use bytes::Bytes;
use crustacean_backup::{uid::Uid, wire::Reader};
use crustacean_console::{
    completion::completions,
    desk::{Desk, Errand, Examination, Place, Presence, Reboot, Sampling, Scan, Verdict},
    hints::hint,
    manual::Manual,
    session::Extent,
    settings::{Choice, Settings, Stop},
    shell::{Greeting, Shell, Source},
    switches::Catalogue,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowTransaction, RawTransaction},
    file_backup::{explained, lossy},
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished, sought, started},
    management::{FlowOffice, OFFICE, text_of},
    memory::Items,
};

type RawConsole = c_void;
type Write = extern "C-unwind" fn(Items<u8>);
type Start = extern "C-unwind" fn(*mut RawConsole) -> *mut RawOperation;
type StartWith = extern "C-unwind" fn(*mut RawConsole, Items<u8>) -> *mut RawOperation;
type Decode = extern "C-unwind" fn(Items<u8>) -> Outcome;
type Receive = extern "C-unwind" fn(*mut c_void, Items<u8>);
type Equip = extern "C-unwind" fn(*mut c_void, Choice, Items<u8>, Items<u8>);

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
}

#[repr(C)]
pub struct RawConsoleRelease {
    package: Items<u8>,
    version: Items<u8>,
    source: Items<u8>,
    build: Items<u8>,
    cluster_file: Items<u8>,
    protocol: u64,
}

#[repr(C)]
pub struct RawLimits {
    memory: u64,
    api_version: i32,
    timeout: i32,
}

#[repr(C)]
struct RawErrand {
    words: Items<Items<u8>>,
    transaction: *mut RawTransaction,
    alarm: *mut Eventual<()>,
    version: i64,
    is_open: i32,
}

#[repr(C)]
struct RawScan {
    ceiling: i64,
    interval: i64,
    enabled: i32,
    restart: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawConsoleDesk {
    console: *mut RawConsole,
    say: Write,
    complain: Write,
    flush: extern "C-unwind" fn(),
    begin: extern "C-unwind" fn(*mut RawConsole, Place) -> *mut RawTransaction,
    enter_tenant: StartWith,
    leave_tenant: extern "C-unwind" fn(*mut RawConsole),
    read_line: StartWith,
    remember: extern "C-unwind" fn(*mut RawConsole, Items<u8>),
    interrupted: extern "C-unwind" fn() -> *mut RawOperation,
    connected: Start,
    show_status: Start,
    letters: extern "C-unwind" fn(i32) -> *mut c_void,
    reboot: extern "C-unwind" fn(*mut RawConsole, Items<u8>, Examination, i32) -> *mut RawOperation,
    snapshot: extern "C-unwind" fn(*mut RawConsole, Items<u8>, Items<u8>) -> *mut RawOperation,
    recover_into: StartWith,
    advance: extern "C-unwind" fn(*mut RawConsole, i64) -> *mut RawOperation,
    sampling: Start,
    second_address: Decode,
    partner: Decode,
    canonical: Decode,
    schema: extern "C-unwind" fn() -> Outcome,
    scan: extern "C-unwind" fn(Items<u8>, *mut RawScan) -> Outcome,
    scan_record: extern "C-unwind" fn(Items<u8>, RawScan) -> Outcome,
    perform: extern "C-unwind" fn(*mut RawConsole, RawErrand) -> *mut RawOperation,
}

#[derive(Clone)]
struct FlowDesk {
    host: FlowOffice,
    raw: RawConsoleDesk,
}

impl Desk for FlowDesk {
    type Host = FlowOffice;
    type Transaction = FlowTransaction;

    fn host(&self) -> &FlowOffice {
        &self.host
    }

    fn begin(&self, place: Place) -> FlowTransaction {
        FlowTransaction::received((self.raw.begin)(self.raw.console, place))
    }

    fn enter_tenant(&self, name: &[u8]) -> Operation<Presence> {
        started((self.raw.enter_tenant)(self.raw.console, name.into()))
            .map_ok(|found| match found {
                0 => Presence::Missing,
                _ => Presence::Known,
            })
            .boxed_local()
    }

    fn leave_tenant(&self) {
        (self.raw.leave_tenant)(self.raw.console);
    }

    fn say(&self, text: &[u8]) {
        (self.raw.say)(text.into());
    }

    fn complain(&self, text: &[u8]) {
        (self.raw.complain)(text.into());
    }

    fn flush(&self) {
        (self.raw.flush)();
    }

    fn reason(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>> {
        sought((self.raw.read_line)(
            self.raw.console,
            prompt.as_bytes().into(),
        ))
        .map_ok(|line| line.map(Bytes::from))
        .boxed_local()
    }

    fn remember(&self, line: &[u8]) {
        (self.raw.remember)(self.raw.console, line.into());
    }

    fn interrupted(&self) -> Operation<()> {
        finished((self.raw.interrupted)())
    }

    fn connected(&self) -> Operation<()> {
        finished((self.raw.connected)(self.raw.console))
    }

    fn show_status(&self) -> Operation<()> {
        finished((self.raw.show_status)(self.raw.console))
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }

    fn letters(&self, count: usize) -> String {
        lossy((self.raw.letters)(count as i32))
    }

    fn reboot(&self, addresses: &[u8], reboot: Reboot) -> Operation<u64> {
        let Reboot {
            examination,
            seconds,
        } = reboot;
        let addresses = addresses.into();
        started((self.raw.reboot)(
            self.raw.console,
            addresses,
            examination,
            seconds,
        ))
    }

    fn snapshot(&self, id: &str, command: &[u8]) -> Operation<()> {
        let id = id.as_bytes().into();
        finished((self.raw.snapshot)(self.raw.console, id, command.into()))
    }

    fn recover_into(&self, datacenter: &[u8]) -> Operation<()> {
        finished((self.raw.recover_into)(self.raw.console, datacenter.into()))
    }

    fn advance(&self, version: Version) -> Operation<()> {
        finished((self.raw.advance)(self.raw.console, version.0))
    }

    fn sampling(&self) -> Operation<Sampling> {
        fetched((self.raw.sampling)(self.raw.console))
            .map(|sampling| {
                let sampling = sampling?;
                let mut reader = Reader::new(&sampling);
                Ok(Sampling {
                    rate: f64::from_bits(reader.u64()?),
                    size: reader.u64()? as i64,
                })
            })
            .boxed_local()
    }

    fn second_address(&self, worker: &[u8]) -> Result<Option<Bytes>, Fault> {
        text_of((self.raw.second_address)(worker.into()))
    }

    fn partner(&self, listing: &[u8]) -> Result<Option<Uid>, Fault> {
        let partner = text_of((self.raw.partner)(listing.into()))?;
        let read = |partner: Bytes| Uid::read(&mut Reader::new(&partner));
        partner.map(read).transpose()
    }

    fn scan(&self, stored: &[u8]) -> Result<Scan, Fault> {
        let mut raw = RawScan {
            ceiling: 0,
            interval: 0,
            enabled: 0,
            restart: 0,
        };
        (self.raw.scan)(stored.into(), &raw mut raw).finished()?;
        Ok(Scan {
            enabled: raw.enabled != 0,
            restart: raw.restart != 0,
            ceiling: raw.ceiling,
            interval: raw.interval,
        })
    }

    fn scan_record(&self, stored: &[u8], scan: Scan) -> Result<Bytes, Fault> {
        let raw = RawScan {
            ceiling: scan.ceiling,
            interval: scan.interval,
            enabled: i32::from(scan.enabled),
            restart: i32::from(scan.restart),
        };
        text_of((self.raw.scan_record)(stored.into(), raw)).map(Option::unwrap_or_default)
    }

    fn schema(&self) -> Result<Bytes, Fault> {
        text_of((self.raw.schema)()).map(Option::unwrap_or_default)
    }

    fn canonical(&self, place: &[u8]) -> Result<Bytes, Fault> {
        text_of((self.raw.canonical)(place.into())).map(Option::unwrap_or_default)
    }

    fn delegate(&self, errand: Errand<'_, FlowTransaction>) -> Operation<Verdict> {
        let words: Vec<Items<u8>> = errand
            .words
            .iter()
            .map(|word| word.deref().into())
            .collect();
        let raw = RawErrand {
            words: Items::from(&words[..]),
            transaction: errand
                .transaction
                .as_ref()
                .map_or(std::ptr::null_mut(), FlowTransaction::raw),
            alarm: errand
                .alarm
                .map_or(std::ptr::null_mut(), |alarm| Box::into_raw(Box::new(alarm))),
            version: errand.version.0,
            is_open: i32::from(errand.extent == Extent::Open),
        };
        started((self.raw.perform)(self.raw.console, raw))
            .map_ok(|done| Verdict::of(done != 0))
            .boxed_local()
    }
}

unsafe fn owned(text: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

impl RawConsoleRelease {
    fn title(&self) -> String {
        let (package, version) = unsafe { (owned(&self.package), owned(&self.version)) };
        format!("FoundationDB CLI {package} (v{version})\n")
    }

    fn details(&self) -> String {
        let source = unsafe { owned(&self.source) };
        let title = self.title();
        format!(
            "{title}source version {source}\nprotocol {:x}\n",
            self.protocol
        )
    }

    fn usage(&self, name: &str) -> String {
        Manual::usage(&self.title(), name, &unsafe { owned(&self.cluster_file) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_receive(
    words: Items<Items<u8>>,
    release: RawConsoleRelease,
    show_status: extern "C-unwind" fn(Items<u8>) -> i32,
    say: Write,
    complain: Write,
    status: *mut i32,
) -> *mut Settings {
    let words = unsafe { words.as_slice() }.iter();
    let mut words = words.map(|word| unsafe { owned(word) });
    let name = words.next().unwrap_or_default();
    let tell = |write: Write, text: &str, code: i32| {
        write(text.as_bytes().into());
        code
    };
    let refused = |stop| match stop {
        Stop::Misused => tell(say, &release.usage(&name), 1),
        Stop::Refused(complaint) => tell(complain, &complaint, 1),
        Stop::Help => tell(say, &release.usage(&name), 0),
        Stop::Version => tell(say, &release.details(), 0),
        Stop::BuildFlags => tell(say, &unsafe { owned(&release.build) }, 0),
        Stop::ShowStatus(path) => show_status(path.as_bytes().into()),
    };
    match Settings::read(words, |warning| complain(warning.as_bytes().into())) {
        Ok(settings) => Box::into_raw(Box::new(settings)),
        Err(stop) => {
            unsafe { status.write(refused(stop)) };
            std::ptr::null_mut()
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_limits(settings: *const Settings) -> RawLimits {
    let settings = unsafe { &*settings };
    RawLimits {
        memory: settings.memory,
        api_version: settings.api_version,
        timeout: settings.timeout,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_equip(
    settings: *const Settings,
    outfit: *mut c_void,
    equip: Equip,
) {
    let settings = unsafe { &*settings };
    let given = settings.given().iter();
    given
        .filter(|given| given.choice != Choice::Knob)
        .for_each(|given| {
            let text = given.text.as_bytes().into();
            equip(outfit, given.choice, Items::NONE, text);
        });
    settings.knobs.iter().for_each(|knob| {
        let (name, value) = (knob.name.as_bytes(), knob.value.as_bytes());
        equip(outfit, Choice::Knob, name.into(), value.into());
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_run(
    settings: *mut Settings,
    desk: RawConsoleDesk,
    completion: RawCompletion,
) -> u64 {
    let settings = unsafe { Box::from_raw(settings) };
    let commands = settings.text(Choice::Commands);
    let source = match (commands, settings.has(Choice::WithoutStatus)) {
        (Some(commands), _) => Source::Given(Bytes::copy_from_slice(commands.as_bytes())),
        (None, true) => Source::Prompt(Greeting::WithoutStatus),
        (None, false) => Source::Prompt(Greeting::WithStatus),
    };
    let desk = FlowDesk {
        host: OFFICE,
        raw: desk,
    };
    completion.run(async move {
        let verdict = Shell::new(desk).run(source).await?;
        Ok(u64::from(verdict == Verdict::Failed))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_silence(alarm: *const Eventual<()>) {
    unsafe { &*alarm }.cancel();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_forget(alarm: *mut Eventual<()>) {
    drop(unsafe { Box::from_raw(alarm) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_complete(
    text: Items<u8>,
    list: *mut c_void,
    add: Receive,
) {
    let text = unsafe { text.as_slice() };
    completions(&Manual::default(), &Catalogue::default(), text)
        .iter()
        .for_each(|completion| add(list, completion[..].into()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_hint(
    text: Items<u8>,
    shown: *mut c_void,
    show: Receive,
) {
    hint(&Manual::default(), unsafe { text.as_slice() })
        .iter()
        .for_each(|hint| show(shown, hint.as_bytes().into()));
}
