use crate::{
    envelope::Kind,
    ids::{PageId, QueueId},
    leaf::ExtentPlace,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Scattered,
    Extents,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Fresh,
    Within(PageId),
}

impl Reach {
    pub const UNKNOWN: Self = Self::Within(PageId::NONE);

    pub fn after(place: ExtentPlace, page: PageId) -> Self {
        match page == place.last {
            true => Self::Fresh,
            false => Self::Within(place.last),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Binding {
    pub queue: QueueId,
    pub shape: Shape,
    pub extent_pages: u32,
}

impl Binding {
    pub fn kind(&self) -> Kind {
        match self.shape {
            Shape::Scattered => Kind::StandaloneQueue,
            Shape::Extents => Kind::ExtentQueue,
        }
    }

    pub fn place(&self, page: PageId, reach: Reach) -> ExtentPlace {
        match (self.shape, reach) {
            (Shape::Scattered, _) => ExtentPlace::NOWHERE,
            (Shape::Extents, Reach::Fresh) => ExtentPlace {
                current: page,
                last: page.plus(self.extent_pages).minus(1),
            },
            (Shape::Extents, Reach::Within(last)) => ExtentPlace {
                current: page,
                last,
            },
        }
    }
}
