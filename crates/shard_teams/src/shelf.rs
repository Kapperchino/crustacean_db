use std::{collections::HashMap, marker::PhantomData};

pub struct Key<T>(u64, PhantomData<fn() -> T>);

impl<T> Clone for Key<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Key<T> {}

impl<T> PartialEq for Key<T> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<T> Eq for Key<T> {}

impl<T> From<Key<T>> for u64 {
    fn from(key: Key<T>) -> Self {
        key.0
    }
}

impl<T> From<u64> for Key<T> {
    fn from(name: u64) -> Self {
        Self(name, PhantomData)
    }
}

pub struct Taken<T> {
    pub position: usize,
    pub item: T,
}

pub struct Shelf<T> {
    order: Vec<Key<T>>,
    items: HashMap<u64, T>,
}

impl<T> Default for Shelf<T> {
    fn default() -> Self {
        Self {
            order: Vec::new(),
            items: HashMap::new(),
        }
    }
}

impl<T> Shelf<T> {
    pub fn push(&mut self, key: Key<T>, item: T) {
        self.order.push(key);
        self.items.insert(key.0, item);
    }

    pub fn count(&self) -> usize {
        self.order.len()
    }

    pub fn get(&self, key: Key<T>) -> Option<&T> {
        self.items.get(&key.0)
    }

    pub fn get_mut(&mut self, key: Key<T>) -> Option<&mut T> {
        self.items.get_mut(&key.0)
    }

    pub fn keys(&self) -> &[Key<T>] {
        &self.order
    }

    pub fn for_each(&mut self, work: impl FnMut(&mut T)) {
        self.items.values_mut().for_each(work);
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.order.iter().map(|key| &self.items[&key.0])
    }

    pub fn take(&mut self, key: Key<T>) -> Option<Taken<T>> {
        let position = remove_first(&mut self.order, |held| *held == key)?;
        let item = self.items.remove(&key.0)?;
        Some(Taken { position, item })
    }

    pub fn discard(&mut self, unwanted: impl Fn(&T) -> bool) -> Vec<usize> {
        let items = &self.items;
        let positions = remove_all(&mut self.order, |key| unwanted(&items[&key.0]));
        self.items.retain(|_, item| !unwanted(item));
        positions
    }
}

pub fn remove_first<T>(items: &mut Vec<T>, unwanted: impl Fn(&T) -> bool) -> Option<usize> {
    let position = items.iter().position(unwanted)?;
    items.swap_remove(position);
    Some(position)
}

pub fn remove_all<T>(items: &mut Vec<T>, unwanted: impl Fn(&T) -> bool) -> Vec<usize> {
    let mut positions = Vec::new();
    let mut position = 0;
    while position < items.len() {
        match unwanted(&items[position]) {
            true => {
                items.swap_remove(position);
                positions.push(position);
            }
            false => position += 1,
        }
    }
    positions
}
