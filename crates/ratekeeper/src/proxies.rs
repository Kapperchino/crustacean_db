use crustacean_runtime::event::{Event, Reporter, Severity};

use crate::{
    cluster::Row,
    configuration::{CONFIGURATION, leading_number},
};

const UNSET: i32 = -1;

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct ProxyKnobs {
    pub most_grv: i32,
    pub commit_share: i32,
}

#[derive(Clone, Copy, Debug)]
struct Proxies {
    commit: i32,
    grv: i32,
}

#[derive(Clone, Copy, Debug)]
struct Wanted {
    commit: i32,
    grv: i32,
    total: i32,
}

impl Wanted {
    fn new(rows: &[Row]) -> Self {
        let count = |name: &[u8]| {
            rows.iter()
                .find(|row| row.key.strip_prefix(CONFIGURATION.begin) == Some(name))
                .map_or(UNSET, |row| leading_number(&row.value))
        };
        Self {
            commit: count(b"commit_proxies"),
            grv: count(b"grv_proxies"),
            total: count(b"proxies"),
        }
    }

    fn divided(self, current: Proxies, knobs: ProxyKnobs) -> Proxies {
        let Self { commit, grv, total } = self;
        match (commit, grv) {
            (1.., UNSET) if total > commit => Proxies {
                grv: total - commit,
                ..current
            },
            (1.., UNSET) => Proxies {
                commit: total - 1,
                grv: 1,
            },
            (UNSET, 1..) if total > grv => Proxies {
                commit: total - current.grv,
                ..current
            },
            (UNSET, 1..) => Proxies {
                commit: 1,
                grv: total - 1,
            },
            (UNSET, UNSET) => {
                let grv = (total / (knobs.commit_share + 1))
                    .min(knobs.most_grv)
                    .max(1);
                Proxies {
                    commit: total - grv,
                    grv,
                }
            }
            _ => current,
        }
    }

    fn events(self, current: Proxies, divided: Proxies) -> [Event; 2] {
        let event = |kind| Event::new(Severity::Debug, kind).by(Reporter::Nobody);
        [
            event(c"OverwriteProxiesCount")
                .detail(c"CPCount", i64::from(current.commit))
                .detail(c"MutableCPCount", i64::from(self.commit))
                .detail(c"GrvCount", i64::from(current.grv))
                .detail(c"MutableGrvCPCount", i64::from(self.grv))
                .detail(c"MutableProxiesCount", i64::from(self.total)),
            event(c"OverwriteProxiesCountResult")
                .detail(c"CommitProxyCount", i64::from(divided.commit))
                .detail(c"GrvProxyCount", i64::from(divided.grv))
                .detail(c"ProxyCount", i64::from(self.total)),
        ]
    }
}

pub fn proxy_events(rows: &[Row], knobs: ProxyKnobs) -> Vec<Event> {
    let wanted = Wanted::new(rows);
    let mut events = Vec::new();
    let mut divide = |current| match wanted.total > 1 {
        true => {
            let divided = wanted.divided(current, knobs);
            events.extend(wanted.events(current, divided));
            divided
        }
        false => current,
    };
    let unset = Proxies {
        commit: UNSET,
        grv: UNSET,
    };
    rows.iter().fold(unset, |current, row| {
        let number = leading_number(&row.value);
        let (commit, grv) = (number, number);
        match (row.key.strip_prefix(CONFIGURATION.begin), number) {
            (Some(b"commit_proxies"), UNSET) => divide(Proxies { commit, ..current }),
            (Some(b"commit_proxies"), _) => Proxies { commit, ..current },
            (Some(b"grv_proxies"), UNSET) => divide(Proxies { grv, ..current }),
            (Some(b"grv_proxies"), _) => Proxies { grv, ..current },
            (Some(b"proxies"), _) => divide(current),
            _ => current,
        }
    });
    events
}
