use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use bytes::Bytes;
use crustacean_core::mutation::Mutation;
use tokio::sync::Notify;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Post {
    key: Bytes,
    lookout: u64,
}

impl Post {
    fn first(key: &Bytes) -> Self {
        Self {
            key: key.clone(),
            lookout: u64::MIN,
        }
    }

    fn last(key: &Bytes) -> Self {
        Self {
            key: key.clone(),
            lookout: u64::MAX,
        }
    }
}

#[derive(Default)]
struct Posts {
    opened: u64,
    alarms: BTreeMap<Post, Arc<Notify>>,
}

#[derive(Clone, Default)]
pub struct Lookouts(Arc<Mutex<Posts>>);

impl Lookouts {
    pub fn over(&self, keys: impl IntoIterator<Item = Bytes>) -> Lookout {
        let alarm = Arc::new(Notify::new());
        let mut posts = self.locked();
        posts.opened += 1;
        let lookout = posts.opened;
        let manned: Vec<_> = keys.into_iter().map(|key| Post { key, lookout }).collect();
        posts
            .alarms
            .extend(manned.iter().map(|post| (post.clone(), alarm.clone())));
        Lookout {
            posts: manned,
            alarm,
            lookouts: self.clone(),
        }
    }

    pub fn alert(&self, mutations: &[Mutation]) {
        let Posts { alarms, .. } = &*self.locked();
        mutations.iter().for_each(|mutation| match mutation {
            Mutation::Set { key, .. } | Mutation::Atomic { key, .. } => alarms
                .range(Post::first(key)..=Post::last(key))
                .for_each(|(_, alarm)| alarm.notify_one()),
            Mutation::ClearRange(range) => alarms
                .range(Post::first(range.begin())..Post::first(range.end()))
                .for_each(|(_, alarm)| alarm.notify_one()),
        });
    }

    fn locked(&self) -> MutexGuard<'_, Posts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Lookout {
    posts: Vec<Post>,
    alarm: Arc<Notify>,
    lookouts: Lookouts,
}

impl Lookout {
    pub async fn alerted(&self) {
        self.alarm.notified().await;
    }
}

impl Drop for Lookout {
    fn drop(&mut self) {
        let mut posts = self.lookouts.locked();
        self.posts.iter().for_each(|post| {
            posts.alarms.remove(post);
        });
    }
}
