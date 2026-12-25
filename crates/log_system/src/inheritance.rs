use crustacean_core::tag::{Locality, Tag};

use crate::{placement::Placement, roster::Draw};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Single,
    Split(usize),
}

impl Layout {
    fn tags(self) -> Vec<Tag> {
        match self {
            Self::Single => vec![Tag::TRANSACTION_STATE],
            Self::Split(count) => numbered(Locality::TRANSACTION_STATE, count).collect(),
        }
    }

    fn successor(self, tag: Tag) -> Tag {
        match (tag, self) {
            (Tag::TRANSACTION_STATE, _) | (_, Self::Single) => Tag::TRANSACTION_STATE,
            (_, Self::Split(count)) => wrapped(tag, count),
        }
    }
}

#[derive(Clone, Debug)]
pub struct StateTags {
    pub inherited: Vec<Layout>,
    pub current: Layout,
}

impl StateTags {
    fn inherited(&self) -> Vec<Tag> {
        self.inherited
            .iter()
            .flat_map(|layout| layout.tags())
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heir {
    Primary,
    Satellite,
    Remote,
}

#[derive(Clone, Debug)]
pub struct Succession {
    pub region: Locality,
    pub tags: Vec<Tag>,
    pub old_router_tags: usize,
    pub router_tags: usize,
    pub state: Option<StateTags>,
}

#[derive(Clone, Copy)]
enum Care {
    Replicated(Tag),
    Entrusted,
}

struct Bequest {
    tag: Tag,
    care: Care,
}

impl Succession {
    pub fn stored(&self, heir: Heir) -> Vec<Tag> {
        let regional = match heir {
            Heir::Primary | Heir::Remote => self.regional().collect(),
            Heir::Satellite => Vec::new(),
        };
        let state = self.state.iter().flat_map(|state| state.current.tags());
        regional.into_iter().chain(state).collect()
    }

    pub fn recovered(
        &self,
        heir: Heir,
        servers: usize,
        placement: &mut Placement,
        draw: &mut Draw,
    ) -> Vec<Vec<Tag>> {
        let bequests = self.bequests(heir).into_iter();
        bequests.fold(vec![Vec::new(); servers], |mut shares, bequest| {
            let holders = match bequest.care {
                Care::Replicated(placed_as) => placement.servers_for([placed_as], draw),
                Care::Entrusted => vec![placement.preferred(bequest.tag)],
            };
            holders
                .into_iter()
                .for_each(|server| shares[server].push(bequest.tag));
            shares
        })
    }

    fn regional(&self) -> impl Iterator<Item = Tag> {
        let everywhere = self.region == Locality::SPECIAL;
        self.tags
            .iter()
            .copied()
            .filter(move |tag| everywhere || tag.locality == self.region || tag.locality.0 < 0)
    }

    fn bequests(&self, heir: Heir) -> Vec<Bequest> {
        let kept = |tag| Bequest {
            tag,
            care: Care::Replicated(tag),
        };
        let routers = numbered(Locality::LOG_ROUTER, self.old_router_tags);
        let state = self.state.iter().flat_map(|state| {
            state.inherited().into_iter().map(|tag| Bequest {
                tag,
                care: Care::Replicated(state.current.successor(tag)),
            })
        });
        match (heir, self.old_router_tags, self.router_tags) {
            (Heir::Primary, ..) => {
                let entrusted = routers.map(|tag| Bequest {
                    tag,
                    care: Care::Entrusted,
                });
                self.regional()
                    .map(kept)
                    .chain(entrusted)
                    .chain(state)
                    .collect()
            }
            (Heir::Satellite, _, 0) => state.collect(),
            (Heir::Satellite, _, count) => {
                let wrapped = routers.map(|tag| Bequest {
                    tag,
                    care: Care::Replicated(wrapped(tag, count)),
                });
                wrapped.chain(state).collect()
            }
            (Heir::Remote, 0, _) => self.regional().map(kept).chain(state).collect(),
            (Heir::Remote, ..) => Vec::new(),
        }
    }
}

fn numbered(locality: Locality, count: usize) -> impl Iterator<Item = Tag> {
    (0..count).map(move |id| Tag {
        locality,
        id: id as u16,
    })
}

fn wrapped(tag: Tag, count: usize) -> Tag {
    Tag {
        id: (usize::from(tag.id) % count) as u16,
        ..tag
    }
}
