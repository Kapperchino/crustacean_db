use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{promise::Promised, trigger::Trigger};

#[derive(Default)]
pub struct Alarms(RefCell<BTreeMap<Bytes, Rc<Trigger>>>);

pub struct Alarm {
    alarms: Rc<Alarms>,
    key: Bytes,
    trigger: Rc<Trigger>,
}

impl Alarm {
    pub fn rung(&self) -> Promised<()> {
        self.trigger.next()
    }
}

impl Drop for Alarm {
    fn drop(&mut self) {
        self.alarms.forget(&self.key, &self.trigger);
    }
}

impl Alarms {
    const UNHEARD: usize = 2;

    pub fn set(self: &Rc<Self>, key: &Bytes) -> Alarm {
        let mut alarms = self.0.borrow_mut();
        Alarm {
            alarms: self.clone(),
            key: key.clone(),
            trigger: alarms.entry(key.clone()).or_default().clone(),
        }
    }

    fn forget(&self, key: &Bytes, trigger: &Rc<Trigger>) {
        let mut alarms = self.0.borrow_mut();
        let known = alarms
            .get(key)
            .is_some_and(|known| Rc::ptr_eq(known, trigger));
        if known && Rc::strong_count(trigger) == Self::UNHEARD {
            alarms.remove(key);
        }
    }

    pub fn len(&self) -> usize {
        self.0.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn ring(&self, key: &Bytes) {
        let trigger = self.0.borrow().get(key).cloned();
        trigger.into_iter().for_each(|trigger| trigger.fire());
    }

    pub fn ring_within(&self, range: &KeyRange) {
        let within = range.begin().clone()..range.end().clone();
        let triggers: Vec<_> = match range.is_empty() {
            true => Vec::new(),
            false => {
                let alarms = self.0.borrow();
                alarms
                    .range(within)
                    .map(|(_, trigger)| trigger.clone())
                    .collect()
            }
        };
        triggers.iter().for_each(|trigger| trigger.fire());
    }
}
