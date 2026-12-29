use std::{cell::RefCell, rc::Rc};

use crustacean_blob::{
    evaluation::{ALL_KEYS_END, Stamp},
    fence::{Activity, Holding},
    territory::USER_KEYS_END,
    tiling::Tiling,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::eventual::Eventual;

use crate::worker::{
    granule::{Granule, Opened},
    world::{Held, World},
};

pub struct Serving<W: World> {
    pub history: RefCell<Option<Eventual<()>>>,
    pub updates: RefCell<Option<Eventual<()>>>,
    pub opened: RefCell<Option<Eventual<Rc<Opened>>>>,
    pub granule: Rc<Granule<W>>,
}

impl<W: World> Serving<W> {
    fn cancel_tasks(&self) {
        let opened = self.opened.borrow().clone();
        opened.into_iter().for_each(|opened| opened.cancel());
        for task in [&self.history, &self.updates] {
            let task = task.borrow().clone();
            task.into_iter().for_each(|task| task.cancel());
        }
    }
}

pub struct Tenure<W: World> {
    pub stamp: Stamp,
    pub serving: Option<Rc<Serving<W>>>,
}

impl<W: World> Clone for Tenure<W> {
    fn clone(&self) -> Self {
        Self {
            stamp: self.stamp,
            serving: self.serving.clone(),
        }
    }
}

impl<W: World> Tenure<W> {
    pub fn idle(stamp: Stamp) -> Self {
        Self {
            stamp,
            serving: None,
        }
    }

    pub fn serving(range: KeyRange, stamp: Stamp) -> Self {
        Self {
            stamp,
            serving: Some(Rc::new(Serving {
                granule: Rc::new(Granule::new(range, stamp)),
                opened: RefCell::default(),
                history: RefCell::default(),
                updates: RefCell::default(),
            })),
        }
    }

    pub fn holding(&self) -> Holding {
        Holding {
            stamp: self.stamp,
            activity: match self.serving {
                Some(_) => Activity::Serving,
                None => Activity::Idle,
            },
        }
    }
}

pub struct Post<W: World> {
    pub range: KeyRange,
    pub tenure: Tenure<W>,
}

pub struct Roster<W: World>(RefCell<Tiling<Tenure<W>>>);

impl<W: World> Default for Roster<W> {
    fn default() -> Self {
        Self(RefCell::new(Self::vacant()))
    }
}

impl<W: World> Roster<W> {
    pub fn within(&self, range: &KeyRange) -> Vec<Post<W>> {
        self.0
            .borrow()
            .touching(range)
            .map(|tile| Post {
                range: tile.range,
                tenure: tile.value.clone(),
            })
            .collect()
    }

    pub fn containing(&self, range: &KeyRange) -> Post<W> {
        let posts = self.0.borrow();
        let tile = posts.at(range.begin());
        Post {
            range: tile.range,
            tenure: tile.value.clone(),
        }
    }

    pub fn assign(&self, range: &KeyRange, tenure: Tenure<W>) {
        let former = self.0.borrow_mut().replace(range, tenure);
        drop(former);
    }

    pub fn amend(&self, range: &KeyRange, tenure: Tenure<W>) {
        let former = self.0.borrow_mut().amend(range.begin(), tenure);
        drop(former);
    }

    pub fn dismiss(&self, post: &Post<W>) {
        if let Some(serving) = &post.tenure.serving {
            serving.granule.cancel();
            self.amend(&post.range, Tenure::idle(post.tenure.stamp));
            serving.cancel_tasks();
        }
    }

    pub fn active(&self) -> Vec<Post<W>> {
        self.within(&KeyRange::until_key(USER_KEYS_END))
            .into_iter()
            .filter(|post| {
                let serving = post.tenure.serving.as_ref();
                serving.is_some_and(|serving| serving.granule.is_active())
            })
            .collect()
    }

    pub fn held(&self) -> Vec<Held> {
        self.active()
            .into_iter()
            .map(|post| Held {
                range: post.range,
                stamp: post.tenure.stamp,
            })
            .collect()
    }

    pub fn clear(&self) {
        drop(self.0.replace(Self::vacant()));
    }

    pub fn vacate(&self) {
        drop(self.0.replace(Self::vacant()).vacate());
    }

    fn vacant() -> Tiling<Tenure<W>> {
        Tiling::new(Tenure::idle(Stamp::default()), ALL_KEYS_END)
    }
}
