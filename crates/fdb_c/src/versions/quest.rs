use std::{
    ffi::c_int,
    ptr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{host::Host, priority::Priority};

use crate::{
    clients::Client,
    convert::lock,
    errors::checked,
    exports::Api,
    future::FdbFuture,
    network::{api_version, post, seat},
    transaction::FdbTransaction,
    versions::{
        Chosen, Station,
        hub::Hub,
        lodging::Lodging,
        relay::{Ending, Inner, Relay},
        signal::Signal,
    },
};

const TIMEOUT: c_int = 500;
const PERSISTENT: [c_int; 4] = [500, 501, 502, 2000];
const FIRST_WITH_PERSISTENT_OPTIONS: c_int = 610;

pub struct Held {
    client: Arc<Client>,
    transaction: *mut FdbTransaction,
}

unsafe impl Send for Held {}
unsafe impl Sync for Held {}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(destroy) = self.client.api.fdb_transaction_destroy {
            unsafe { destroy(self.transaction) };
        }
    }
}

impl Held {
    pub fn new(client: &Arc<Client>, transaction: *mut FdbTransaction) -> Self {
        Self {
            client: client.clone(),
            transaction,
        }
    }

    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub fn transaction(&self) -> *mut FdbTransaction {
        self.transaction
    }

    fn choose(&self, chosen: &Chosen) -> Result<(), ErrorCode> {
        let set = self.client.api.fdb_transaction_set_option;
        let set = set.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
        let (value, length) = chosen.parts();
        checked(unsafe { set(self.transaction, chosen.code, value, length) })
    }
}

#[derive(Clone)]
pub struct Service {
    pub held: Option<Arc<Held>>,
    pub changed: Arc<Signal>,
}

struct Affairs {
    service: Service,
    chosen: Vec<Chosen>,
    began: Instant,
    given_up: Arc<Signal>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Options {
    AlreadyApplied,
    Missing,
}

pub enum Origin {
    Database(Arc<Hub>),
    Tenant(Arc<Lodging>),
}

impl Origin {
    fn hub(&self) -> &Arc<Hub> {
        match self {
            Self::Database(hub) => hub,
            Self::Tenant(lodging) => lodging.hub(),
        }
    }

    fn service(&self) -> Service {
        match self {
            Self::Database(hub) => hub.begin(),
            Self::Tenant(lodging) => lodging.begin(),
        }
    }
}

pub struct Quest {
    origin: Origin,
    affairs: Mutex<Affairs>,
    timer: Arc<AtomicU64>,
    this: Weak<Self>,
}

impl Drop for Quest {
    fn drop(&mut self) {
        self.stop_timer();
        let given_up = lock(&self.affairs).given_up.clone();
        given_up.tell(ErrorCode::TRANSACTION_CANCELLED);
    }
}

fn patience(chosen: &Chosen) -> Result<Duration, ErrorCode> {
    let value = chosen.value.as_deref();
    let number = value.and_then(|value| value.try_into().ok());
    let milliseconds = number
        .map(i64::from_le_bytes)
        .filter(|number| (0..=i64::from(i32::MAX)).contains(number));
    let milliseconds = milliseconds.ok_or(ErrorCode::INVALID_OPTION_VALUE)?;
    Ok(Duration::from_millis(milliseconds as u64))
}

impl Quest {
    pub fn begin(origin: Origin) -> Arc<Self> {
        let (service, chosen) = (origin.service(), origin.hub().transaction_defaults());
        let quest = Arc::new_cyclic(|this| Self {
            origin,
            affairs: Mutex::new(Affairs {
                service: service.clone(),
                chosen,
                began: Instant::now(),
                given_up: Arc::default(),
            }),
            timer: Arc::default(),
            this: this.clone(),
        });
        quest.equip(&service, Options::AlreadyApplied);
        quest
    }

    pub fn service(&self) -> Service {
        lock(&self.affairs).service.clone()
    }

    fn stop_timer(&self) {
        self.timer.fetch_add(1, Ordering::AcqRel);
    }

    fn start_timer(&self, limit: Duration) {
        let (began, given_up) = {
            let affairs = lock(&self.affairs);
            (affairs.began, affairs.given_up.clone())
        };
        let started = self.timer.fetch_add(1, Ordering::AcqRel) + 1;
        let timer = self.timer.clone();
        if !limit.is_zero() {
            post(move || {
                if let Some(network) = seat() {
                    let host = network.station().clone();
                    let left = limit.saturating_sub(began.elapsed()).as_secs_f64();
                    let elapsed = host.pause(left, Priority::DEFAULT_DELAY);
                    host.spawn(Box::pin(async move {
                        elapsed.await.unwrap_or_default();
                        if timer.load(Ordering::Acquire) == started {
                            given_up.tell(ErrorCode::TRANSACTION_TIMED_OUT);
                        }
                    }));
                }
            });
        }
    }

    fn chosen(&self) -> (Vec<Chosen>, Option<Chosen>) {
        let chosen = lock(&self.affairs).chosen.clone();
        let (mut limits, others): (Vec<Chosen>, Vec<Chosen>) = chosen
            .into_iter()
            .partition(|chosen| chosen.code == TIMEOUT);
        (others, limits.pop())
    }

    fn equip(&self, service: &Service, options: Options) {
        match (&service.held, options) {
            (Some(_), Options::AlreadyApplied) => {}
            (Some(held), Options::Missing) => {
                let (others, limit) = self.chosen();
                others.iter().chain(&limit).for_each(|chosen| {
                    held.choose(chosen).unwrap_or_default();
                });
                self.stop_timer();
            }
            (None, _) => {
                let (_, limit) = self.chosen();
                let limit = limit.as_ref().map(patience).transpose();
                limit
                    .unwrap_or_default()
                    .into_iter()
                    .for_each(|limit| self.start_timer(limit));
            }
        }
    }

    fn renew(&self, options: Options) {
        let service = self.origin.service();
        self.equip(&service, options);
        let earlier = std::mem::replace(&mut lock(&self.affairs).service, service);
        drop(earlier);
    }

    pub fn move_on(&self) {
        self.renew(Options::Missing);
    }

    pub fn reset(&self) {
        self.stop_timer();
        let given_up = {
            let mut affairs = lock(&self.affairs);
            affairs.chosen = self.origin.hub().transaction_defaults();
            affairs.began = Instant::now();
            std::mem::take(&mut affairs.given_up)
        };
        given_up.tell(ErrorCode::TRANSACTION_CANCELLED);
        self.renew(Options::AlreadyApplied);
    }

    pub fn choose(&self, chosen: Chosen) -> Result<(), ErrorCode> {
        let is_kept =
            api_version() >= FIRST_WITH_PERSISTENT_OPTIONS && PERSISTENT.contains(&chosen.code);
        if is_kept {
            lock(&self.affairs).chosen.push(chosen.clone());
        }
        match (self.service().held, chosen.code) {
            (Some(held), _) => held.choose(&chosen),
            (None, TIMEOUT) => patience(&chosen).map(|limit| self.start_timer(limit)),
            (None, _) => Ok(()),
        }
    }

    pub fn recover(&self, error: c_int) -> *mut FdbFuture {
        match ErrorCode(error) {
            ErrorCode::CLUSTER_VERSION_CHANGED => {
                self.move_on();
                Relay::settled(Ok(()))
            }
            _ => self.pursue(Ending::Recovery(self.this.clone()), |api, transaction| {
                let recover = api.fdb_transaction_on_error?;
                Some(unsafe { recover(transaction, error) })
            }),
        }
    }

    fn pursue(
        &self,
        ending: Ending,
        call: impl FnOnce(&Api, *mut FdbTransaction) -> Option<*mut FdbFuture>,
    ) -> *mut FdbFuture {
        let Service { held, changed } = self.service();
        match held {
            Some(held) => match Inner::of(&held.client, |api| call(api, held.transaction)) {
                Ok(inner) => Relay::start(Some(inner), &[&changed], ending),
                Err(error) => Relay::settled(Err(error)),
            },
            None => self.wait(&changed, ending),
        }
    }

    pub fn wait(&self, changed: &Arc<Signal>, ending: Ending) -> *mut FdbFuture {
        match self.origin.hub().failure() {
            Some(error) => Relay::settled(Err(error)),
            None => {
                let given_up = lock(&self.affairs).given_up.clone();
                Relay::start(None, &[changed, &given_up], ending)
            }
        }
    }

    pub fn note(&self, change: impl FnOnce(&Api, *mut FdbTransaction)) {
        if let Some(held) = self.service().held {
            change(&held.client.api, held.transaction);
        }
    }

    pub fn judge(&self, change: impl FnOnce(&Api, *mut FdbTransaction) -> Option<c_int>) -> c_int {
        let missing = ErrorCode::UNSUPPORTED_OPERATION.0;
        let held = self.service().held;
        held.map_or(0, |held| {
            change(&held.client.api, held.transaction).unwrap_or(missing)
        })
    }
}

impl Station for Quest {
    type Handle = FdbTransaction;

    fn ask(
        &self,
        call: impl FnOnce(&Api, *mut FdbTransaction) -> Option<*mut FdbFuture>,
    ) -> *mut FdbFuture {
        self.pursue(Ending::Plain, call)
    }
}

impl Chosen {
    pub fn parts(&self) -> (*const u8, c_int) {
        match &self.value {
            Some(value) => (value.as_ptr(), value.len() as c_int),
            None => (ptr::null(), 0),
        }
    }

    pub fn new(code: c_int, value: Option<Bytes>) -> Self {
        Self { code, value }
    }
}
