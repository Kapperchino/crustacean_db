use std::ops::{Deref, DerefMut};

use crate::{eventual::Eventual, fault::Fault};

pub struct LastFirst<T>(Vec<T>);

impl<T> LastFirst<T> {
    pub fn push(&mut self, item: T) {
        self.0.push(item);
    }

    pub fn clear(&mut self) {
        while self.0.pop().is_some() {}
    }
}

impl<T> Default for LastFirst<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> FromIterator<T> for LastFirst<T> {
    fn from_iter<I: IntoIterator<Item = T>>(items: I) -> Self {
        Self(items.into_iter().collect())
    }
}

impl<T> Deref for LastFirst<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T> DerefMut for LastFirst<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.0
    }
}

impl<T> Drop for LastFirst<T> {
    fn drop(&mut self) {
        self.clear();
    }
}

pub async fn every<T: Clone + 'static>(
    works: impl IntoIterator<Item = impl Future<Output = Result<T, Fault>> + 'static>,
) -> Result<Vec<T>, Fault> {
    let running: LastFirst<_> = works.into_iter().map(Eventual::launch).collect();
    Eventual::all(running.to_vec()).await?;
    running
        .iter()
        .map(|work| work.outcome().cloned().unwrap_or(Err(Fault::INTERNAL)))
        .collect()
}
