use std::{
    any::Any,
    cell::RefCell,
    collections::HashMap,
    marker::PhantomData,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::network::post;

static ISSUED: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static SEATS: RefCell<HashMap<u64, Rc<dyn Any>>> = RefCell::default();
}

struct Ticket(u64);

impl Drop for Ticket {
    fn drop(&mut self) {
        let Self(number) = *self;
        post(move || {
            let left = SEATS.with_borrow_mut(|seats| seats.remove(&number));
            drop(left);
        });
    }
}

pub struct Remote<T> {
    ticket: Arc<Ticket>,
    kind: PhantomData<fn() -> T>,
}

impl<T> Clone for Remote<T> {
    fn clone(&self) -> Self {
        Self {
            ticket: self.ticket.clone(),
            kind: PhantomData,
        }
    }
}

pub fn issue() -> u64 {
    ISSUED.fetch_add(1, Ordering::Relaxed)
}

pub fn clear() {
    let left = SEATS.take();
    drop(left);
}

fn seated<T: 'static>(number: u64) -> Option<Rc<T>> {
    let seat = SEATS.with_borrow(|seats| seats.get(&number).cloned());
    seat.and_then(|seat| seat.downcast().ok())
}

impl<T: 'static> Remote<T> {
    pub fn seat(make: impl FnOnce() -> T + Send + 'static) -> Self {
        let number = issue();
        post(move || {
            let made: Rc<dyn Any> = Rc::new(make());
            SEATS.with_borrow_mut(|seats| seats.insert(number, made));
        });
        Self {
            ticket: Arc::new(Ticket(number)),
            kind: PhantomData,
        }
    }

    pub fn visit(&self, errand: impl FnOnce(&T) + Send + 'static) {
        let guest = self.clone();
        post(move || {
            if let Some(seat) = guest.here() {
                errand(&seat);
            }
        });
    }

    pub fn here(&self) -> Option<Rc<T>> {
        seated(self.ticket.0)
    }
}
