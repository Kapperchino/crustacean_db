use std::{
    collections::HashMap,
    mem,
    sync::{Arc, Mutex, Weak},
};

use crustacean_core::error::ErrorCode;

use crate::convert::lock;

pub trait Listener: Send + Sync {
    fn told(self: Arc<Self>, news: ErrorCode);
}

enum Audience {
    Waiting {
        joined: u64,
        listeners: HashMap<u64, Weak<dyn Listener>>,
    },
    Told(ErrorCode),
}

pub struct Signal(Mutex<Audience>);

impl Default for Signal {
    fn default() -> Self {
        Self(Mutex::new(Audience::Waiting {
            joined: 0,
            listeners: HashMap::new(),
        }))
    }
}

pub struct Seat {
    signal: Arc<Signal>,
    number: u64,
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut audience = lock(&self.signal.0);
        let left = match &mut *audience {
            Audience::Waiting { listeners, .. } => listeners.remove(&self.number),
            Audience::Told(_) => None,
        };
        drop(audience);
        drop(left);
    }
}

impl Signal {
    pub fn join(self: &Arc<Self>, listener: Weak<dyn Listener>) -> Result<Seat, ErrorCode> {
        match &mut *lock(&self.0) {
            Audience::Told(news) => Err(*news),
            Audience::Waiting { joined, listeners } => {
                *joined += 1;
                listeners.insert(*joined, listener);
                Ok(Seat {
                    signal: self.clone(),
                    number: *joined,
                })
            }
        }
    }

    pub fn tell(&self, news: ErrorCode) {
        let mut audience = lock(&self.0);
        let earlier = match &*audience {
            Audience::Told(_) => None,
            Audience::Waiting { .. } => Some(mem::replace(&mut *audience, Audience::Told(news))),
        };
        drop(audience);
        if let Some(Audience::Waiting { listeners, .. }) = earlier {
            let listeners = listeners.into_values();
            listeners
                .filter_map(|listener| listener.upgrade())
                .for_each(|listener| listener.told(news));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Ear(Mutex<Vec<ErrorCode>>);

    impl Listener for Ear {
        fn told(self: Arc<Self>, news: ErrorCode) {
            lock(&self.0).push(news);
        }
    }

    #[test]
    fn a_signal_reaches_those_who_stayed_and_is_told_once() {
        let signal = Arc::new(Signal::default());
        let [stayed, left] = [(); 2].map(|()| Arc::new(Ear::default()));
        let join = |ear: &Arc<Ear>| {
            let ear: Weak<Ear> = Arc::downgrade(ear);
            signal.join(ear)
        };
        let seat = join(&stayed).ok();
        drop(join(&left));
        signal.tell(ErrorCode::CLUSTER_VERSION_CHANGED);
        signal.tell(ErrorCode::OPERATION_CANCELLED);
        drop(seat);
        assert_eq!(*lock(&stayed.0), [ErrorCode::CLUSTER_VERSION_CHANGED]);
        assert!(lock(&left.0).is_empty());
        let late = join(&left).err();
        assert_eq!(late, Some(ErrorCode::CLUSTER_VERSION_CHANGED));
    }
}
