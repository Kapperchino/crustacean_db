use std::{
    ffi::{c_int, c_void},
    mem, ptr,
    sync::{
        Arc, Condvar, Mutex, PoisonError, Weak,
        atomic::{AtomicPtr, Ordering},
    },
};

use crustacean_core::error::ErrorCode;

use crate::{
    clients::{CallbackPlace, Client, callback_place},
    convert::lock,
    errors::{BLOCKED_FROM_NETWORK_THREAD, FUTURE_NOT_SET, checked},
    exports::Api,
    future::{FdbFuture, Notify},
    network::{ThreadRole, post, thread_role},
    versions::{
        quest::Quest,
        signal::{Listener, Seat, Signal},
    },
};

pub struct Inner {
    client: Arc<Client>,
    future: AtomicPtr<FdbFuture>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let future = self.surrender();
        if let Some(destroy) = self.client.api.fdb_future_destroy
            && !future.is_null()
        {
            unsafe { destroy(future) };
        }
    }
}

impl Inner {
    pub fn new(client: &Arc<Client>, future: *mut FdbFuture) -> Self {
        Self {
            client: client.clone(),
            future: AtomicPtr::new(future),
        }
    }

    pub fn of(
        client: &Arc<Client>,
        call: impl FnOnce(&Api) -> Option<*mut FdbFuture>,
    ) -> Result<Self, ErrorCode> {
        let future = call(&client.api).ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
        Ok(Self::new(client, future))
    }

    pub fn look(&self, read: impl FnOnce(&Api, *mut FdbFuture) -> Option<c_int>) -> c_int {
        match self.future.load(Ordering::Acquire) {
            future if future.is_null() => ErrorCode::FUTURE_RELEASED.0,
            future => read(&self.client.api, future).unwrap_or(ErrorCode::UNSUPPORTED_OPERATION.0),
        }
    }

    pub fn error(&self) -> Result<(), ErrorCode> {
        checked(self.look(|api, future| {
            let ask = api.fdb_future_get_error?;
            Some(unsafe { ask(future) })
        }))
    }

    pub fn listen(&self, notify: Notify, parameter: *mut c_void) -> Result<(), ErrorCode> {
        checked(self.look(|api, future| {
            let listen = api.fdb_future_set_callback?;
            Some(unsafe { listen(future, notify, parameter) })
        }))
    }

    pub fn cancel(&self) {
        self.look(|api, future| {
            let cancel = api.fdb_future_cancel?;
            unsafe { cancel(future) };
            Some(0)
        });
    }

    pub fn release(&self) {
        self.look(|api, future| {
            let release = api.fdb_future_release_memory?;
            unsafe { release(future) };
            Some(0)
        });
    }

    pub fn is_ready(&self) -> bool {
        let ready = self.look(|api, future| {
            let ask = api.fdb_future_is_ready?;
            Some(unsafe { ask(future) })
        });
        ready == 1
    }

    pub fn surrender(&self) -> *mut FdbFuture {
        self.future.swap(ptr::null_mut(), Ordering::AcqRel)
    }
}

#[derive(Clone, Copy)]
struct Callback {
    notify: Notify,
    parameter: *mut c_void,
}

unsafe impl Send for Callback {}

impl Callback {
    fn invoke(self, relay: &Arc<Relay>) {
        let future = Arc::as_ptr(relay).cast_mut().cast();
        unsafe { (self.notify)(future, self.parameter) }
    }

    fn deliver(self, relay: &Arc<Relay>) {
        match (callback_place(), thread_role()) {
            (CallbackPlace::AnyThread, _) | (_, ThreadRole::Network) => self.invoke(relay),
            (CallbackPlace::NetworkThread, ThreadRole::Application) => {
                let relay = relay.clone();
                post(move || self.invoke(&relay));
            }
        }
    }
}

pub enum Ending {
    Plain,
    Recovery(Weak<Quest>),
}

impl Ending {
    fn concluded(self, outcome: Result<(), ErrorCode>) -> Result<(), ErrorCode> {
        match (self, outcome) {
            (Self::Recovery(quest), Err(ErrorCode::CLUSTER_VERSION_CHANGED)) => {
                quest.upgrade().iter().for_each(|quest| quest.move_on());
                Ok(())
            }
            (_, outcome) => outcome,
        }
    }
}

struct Duty {
    seats: Vec<Seat>,
    ending: Ending,
}

enum State {
    Waiting {
        callback: Option<Callback>,
        duty: Option<Duty>,
    },
    Settled(Result<(), ErrorCode>),
}

pub struct Relay {
    inner: Option<Inner>,
    state: Mutex<State>,
    done: Condvar,
}

impl Listener for Relay {
    fn told(self: Arc<Self>, news: ErrorCode) {
        self.settle(Err(news));
        self.inner.iter().for_each(Inner::cancel);
    }
}

impl Relay {
    fn new(inner: Option<Inner>, state: State) -> Arc<Self> {
        Arc::new(Self {
            inner,
            state: Mutex::new(state),
            done: Condvar::new(),
        })
    }

    fn take_duty(&self) -> Option<Duty> {
        match &mut *lock(&self.state) {
            State::Waiting { duty, .. } => duty.take(),
            State::Settled(_) => None,
        }
    }

    fn settle(self: &Arc<Self>, outcome: Result<(), ErrorCode>) {
        if let Some(Duty { seats, ending }) = self.take_duty() {
            drop(seats);
            let outcome = ending.concluded(outcome);
            let settled = State::Settled(outcome);
            let earlier = mem::replace(&mut *lock(&self.state), settled);
            self.done.notify_all();
            if let State::Waiting { callback, .. } = earlier {
                callback
                    .into_iter()
                    .for_each(|callback| callback.deliver(self));
            }
        }
    }

    fn sit(self: &Arc<Self>, signals: &[&Arc<Signal>]) -> Result<(), ErrorCode> {
        let this: Weak<Self> = Arc::downgrade(self);
        let seats: Result<Vec<Seat>, ErrorCode> = signals
            .iter()
            .map(|signal| signal.join(this.clone()))
            .collect();
        let mut seats = seats?;
        if let State::Waiting {
            duty: Some(duty), ..
        } = &mut *lock(&self.state)
        {
            duty.seats.append(&mut seats);
        }
        drop(seats);
        Ok(())
    }

    fn listen(self: &Arc<Self>) {
        if let Some(inner) = &self.inner {
            let parameter = Arc::into_raw(self.clone());
            let listening = inner.listen(arrived, parameter.cast_mut().cast());
            if let Err(error) = listening {
                drop(unsafe { Arc::from_raw(parameter) });
                self.settle(Err(error));
            }
        }
    }

    pub fn is_ready(&self) -> bool {
        matches!(*lock(&self.state), State::Settled(_))
    }

    fn outcome(&self) -> Result<(), ErrorCode> {
        match &*lock(&self.state) {
            State::Waiting { .. } => Err(FUTURE_NOT_SET),
            State::Settled(outcome) => *outcome,
        }
    }
}

unsafe extern "C" fn arrived(_: *mut FdbFuture, parameter: *mut c_void) {
    let relay = unsafe { Arc::from_raw(parameter.cast::<Relay>().cast_const()) };
    let outcome = relay.inner.as_ref().map_or(Ok(()), Inner::error);
    relay.settle(outcome);
}

pub unsafe fn owned(future: *mut FdbFuture) -> Arc<Relay> {
    unsafe { Arc::from_raw(future.cast()) }
}

pub unsafe fn held(future: *mut FdbFuture) -> Arc<Relay> {
    unsafe { Arc::increment_strong_count(future.cast::<Relay>()) };
    unsafe { owned(future) }
}

impl Relay {
    fn handle(self: Arc<Self>) -> *mut FdbFuture {
        Arc::into_raw(self).cast_mut().cast()
    }

    pub fn start(inner: Option<Inner>, signals: &[&Arc<Signal>], ending: Ending) -> *mut FdbFuture {
        let duty = Duty {
            seats: Vec::new(),
            ending,
        };
        let waiting = State::Waiting {
            callback: None,
            duty: Some(duty),
        };
        let relay = Self::new(inner, waiting);
        if let Err(news) = relay.sit(signals) {
            relay.clone().told(news);
        }
        relay.listen();
        relay.handle()
    }

    pub fn settled(outcome: Result<(), ErrorCode>) -> *mut FdbFuture {
        Self::new(None, State::Settled(outcome)).handle()
    }

    pub fn inner(&self) -> Option<&Inner> {
        self.inner.as_ref()
    }

    pub fn look(&self, read: impl FnOnce(&Api, *mut FdbFuture) -> Option<c_int>) -> c_int {
        match (self.outcome(), &self.inner) {
            (Err(error), _) => error.0,
            (Ok(()), Some(inner)) => inner.look(read),
            (Ok(()), None) => ErrorCode::CLIENT_INVALID_OPERATION.0,
        }
    }

    pub fn error(&self) -> c_int {
        self.outcome().map_or_else(|error| error.0, |()| 0)
    }

    pub fn cancel(self: Arc<Self>) {
        self.told(ErrorCode::OPERATION_CANCELLED);
    }

    pub fn release(&self) {
        self.inner.iter().for_each(Inner::release);
    }

    pub fn block(&self) -> Result<(), ErrorCode> {
        match (self.is_ready(), thread_role()) {
            (true, _) => Ok(()),
            (false, ThreadRole::Network) => Err(BLOCKED_FROM_NETWORK_THREAD),
            (false, ThreadRole::Application) => {
                let is_waiting = |state: &mut State| matches!(state, State::Waiting { .. });
                let waited = self
                    .done
                    .wait_while(lock(&self.state), is_waiting)
                    .unwrap_or_else(PoisonError::into_inner);
                drop(waited);
                Ok(())
            }
        }
    }

    pub fn subscribe(
        self: &Arc<Self>,
        notify: Notify,
        parameter: *mut c_void,
    ) -> Result<(), ErrorCode> {
        let wanted = Callback { notify, parameter };
        let immediate = match &mut *lock(&self.state) {
            State::Waiting {
                callback: Some(_), ..
            } => Err(ErrorCode::CLIENT_INVALID_OPERATION),
            State::Waiting { callback, .. } => {
                *callback = Some(wanted);
                Ok(None)
            }
            State::Settled(_) => Ok(Some(wanted)),
        }?;
        immediate
            .into_iter()
            .for_each(|callback: Callback| callback.invoke(self));
        Ok(())
    }
}
