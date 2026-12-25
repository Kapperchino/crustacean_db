use crustacean_exported::exported;
use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::host::{Hosted, Operation};
use crustacean_shard_movement::{
    distributor::{
        realm::{
            Blueprint, Condition, Custom, Layout, Realm, RealmRules, Relic, Scale, Survey, Work,
        },
        reign::reign,
        resumption::{Narration, resume_shards},
    },
    identity::Id,
    inventory::Home,
    lease::Lease,
    team::Team,
    territory::Wish,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    inventory::{RawHome, RawSplit},
    memory::{Items, Span},
    move_database::{FlowDatabase, RawDatabase},
    moves::{self, FlowMover, RawMover},
    shards::RawTeam,
};

type Text = Items<u8>;

#[repr(C)]
pub struct RawRealm {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawBlueprint {
    layout: Layout,
    datacenters: Items<Text>,
    description: Text,
}

#[repr(C)]
struct RawCustom {
    keys: Span,
    replicas: i32,
    description: Text,
}

#[repr(C)]
struct RawSurvey {
    mode: i32,
    homes: usize,
    moves: usize,
    customs: Items<RawCustom>,
    tombstones: Items<Id>,
}

#[repr(C)]
struct RawRelic {
    keys: Span,
    covered: Items<Span>,
    condition: Condition,
    destinations: RawSplit,
    description: Text,
}

type Visit<T> = extern "C-unwind" fn(*mut c_void, &T);

unsafe extern "C-unwind" {
    fn crustacean_realm_close(realm: *mut RawRealm);
    fn crustacean_realm_id(realm: *mut RawRealm) -> Id;
    fn crustacean_realm_rules() -> RealmRules;
    fn crustacean_realm_scale(realm: *mut RawRealm) -> Scale;
    fn crustacean_realm_mover(realm: *mut RawRealm) -> *mut RawMover;
    fn crustacean_realm_open_database(realm: *mut RawRealm) -> NonNull<RawDatabase>;
    fn crustacean_realm_enlist(realm: *mut RawRealm, work: *mut c_void);
    fn crustacean_realm_hold(realm: *mut RawRealm, lease: Lease);
    fn crustacean_realm_resume_audits(realm: *mut RawRealm);
    fn crustacean_realm_watch_configuration(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_load_configuration(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_blueprint(
        realm: *mut RawRealm,
        context: *mut c_void,
        visit: Visit<RawBlueprint>,
    );
    fn crustacean_realm_load_survey(realm: *mut RawRealm, remote: Items<Text>)
    -> *mut RawOperation;
    fn crustacean_realm_survey(realm: *mut RawRealm, context: *mut c_void, visit: Visit<RawSurvey>);
    fn crustacean_realm_home(
        realm: *mut RawRealm,
        index: usize,
        context: *mut c_void,
        visit: Visit<RawHome>,
    );
    fn crustacean_realm_relic(
        realm: *mut RawRealm,
        index: usize,
        context: *mut c_void,
        visit: Visit<RawRelic>,
    );
    fn crustacean_realm_renew(realm: *mut RawRealm);
    fn crustacean_realm_load_tenants(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_found(realm: *mut RawRealm);
    fn crustacean_realm_found_physical(
        realm: *mut RawRealm,
        keys: Span,
        teams: Items<RawTeam>,
        shard: u64,
    );
    fn crustacean_realm_define(realm: *mut RawRealm, keys: Span);
    fn crustacean_realm_assign(realm: *mut RawRealm, keys: Span, teams: Items<RawTeam>);
    fn crustacean_realm_track_again(realm: *mut RawRealm, keys: Span);
    fn crustacean_realm_relocate(realm: *mut RawRealm, keys: Span, motive: i32, cause: i32);
    fn crustacean_realm_abandon(realm: *mut RawRealm, index: usize);
    fn crustacean_realm_restore(realm: *mut RawRealm, index: usize);
    fn crustacean_realm_govern(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_release_government(realm: *mut RawRealm);
    fn crustacean_realm_withdraw_tracker(realm: *mut RawRealm);
    fn crustacean_realm_failed_server(realm: *mut RawRealm) -> Id;
    fn crustacean_realm_heirs(
        realm: *mut RawRealm,
        failed: Id,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Id),
    );
    fn crustacean_realm_dissolve_teams(realm: *mut RawRealm);
    fn crustacean_realm_clear_shards(realm: *mut RawRealm);
    fn crustacean_realm_clear_shards_slowly(realm: *mut RawRealm) -> *mut RawOperation;
}

unsafe fn description(text: &Text) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

fn shown<T>(show: impl FnOnce(*mut c_void)) -> T {
    let mut shown: Option<T> = None;
    show((&raw mut shown).cast());
    shown.expect("the visitor receives an item")
}

unsafe fn keep<T>(context: *mut c_void, item: T) {
    unsafe { *context.cast::<Option<T>>() = Some(item) };
}

struct Charter {
    layout: Layout,
    datacenters: Vec<Bytes>,
    description: String,
}

extern "C-unwind" fn keep_charter(context: *mut c_void, raw: &RawBlueprint) {
    let datacenters = unsafe { raw.datacenters.as_slice() }.iter();
    let charter = Charter {
        layout: raw.layout,
        datacenters: datacenters.map(|name| unsafe { name.to_bytes() }).collect(),
        description: unsafe { description(&raw.description) },
    };
    unsafe { keep(context, charter) };
}

extern "C-unwind" fn keep_survey(context: *mut c_void, raw: &RawSurvey) {
    let customs = unsafe { raw.customs.as_slice() }.iter();
    let survey = Survey {
        mode: raw.mode,
        homes: raw.homes,
        moves: raw.moves,
        customs: customs
            .map(|custom| Custom {
                keys: unsafe { custom.keys.to_range() },
                replicas: custom.replicas,
                description: unsafe { description(&custom.description) },
            })
            .collect(),
        tombstones: unsafe { raw.tombstones.as_slice() }.to_vec(),
    };
    unsafe { keep(context, survey) };
}

extern "C-unwind" fn keep_home(context: *mut c_void, raw: &RawHome) {
    unsafe { keep(context, raw.to_home()) };
}

extern "C-unwind" fn keep_relic(context: *mut c_void, raw: &RawRelic) {
    let covered = unsafe { raw.covered.as_slice() }.first();
    let relic = Relic {
        keys: unsafe { raw.keys.to_range() },
        covered: covered.map(|keys| unsafe { keys.to_range() }),
        condition: raw.condition,
        destinations: unsafe { raw.destinations.to_split() },
        description: unsafe { description(&raw.description) },
    };
    unsafe { keep(context, relic) };
}

extern "C-unwind" fn keep_heir(context: *mut c_void, heir: Id) {
    unsafe { &mut *context.cast::<Vec<Id>>() }.push(heir);
}

struct Court {
    raw: *mut RawRealm,
    host: FlowHost,
    rules: RealmRules,
}

impl Drop for Court {
    fn drop(&mut self) {
        unsafe { crustacean_realm_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowRealm(Rc<Court>);

impl FlowRealm {
    unsafe fn received(raw: *mut RawRealm) -> Self {
        let Id(id) = unsafe { crustacean_realm_id(raw) };
        Self(Rc::new(Court {
            raw,
            host: FlowHost { id },
            rules: unsafe { crustacean_realm_rules() },
        }))
    }

    fn raw(&self) -> *mut RawRealm {
        self.0.raw
    }

    fn scale(&self) -> Scale {
        unsafe { crustacean_realm_scale(self.raw()) }
    }

    fn surveyed(&self) -> Survey {
        shown(|context| unsafe { crustacean_realm_survey(self.raw(), context, keep_survey) })
    }

    fn chartered(&self) -> Blueprint {
        let charter: Charter = shown(|context| unsafe {
            crustacean_realm_blueprint(self.raw(), context, keep_charter);
        });
        Blueprint {
            scale: self.scale(),
            layout: charter.layout,
            datacenters: charter.datacenters,
            description: charter.description,
        }
    }
}

impl Hosted for FlowRealm {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

fn raw_teams(teams: &[Team]) -> Vec<RawTeam> {
    teams.iter().map(RawTeam::from).collect()
}

impl Realm for FlowRealm {
    type Mover = FlowMover;

    fn rules(&self) -> &RealmRules {
        &self.0.rules
    }

    fn mover(&self) -> FlowMover {
        unsafe { FlowMover::received(crustacean_realm_mover(self.raw())) }
    }

    fn open_database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::received(crustacean_realm_open_database(self.raw())) }
    }

    fn enlist(&self, work: Work) {
        unsafe { crustacean_realm_enlist(self.raw(), moves::Work::boxed(work)) };
    }

    fn hold(&self, lease: Lease) {
        unsafe { crustacean_realm_hold(self.raw(), lease) };
    }

    fn resume_audits(&self) {
        unsafe { crustacean_realm_resume_audits(self.raw()) };
    }

    fn watch_configuration(&self) -> Operation<()> {
        finished(unsafe { crustacean_realm_watch_configuration(self.raw()) })
    }

    fn blueprint(&self) -> Operation<Blueprint> {
        let realm = self.clone();
        finished(unsafe { crustacean_realm_load_configuration(self.raw()) })
            .map_ok(move |()| realm.chartered())
            .boxed_local()
    }

    fn survey(&self, remote: &[Option<Bytes>]) -> Operation<Survey> {
        let realm = self.clone();
        let remote: Vec<Text> = remote
            .iter()
            .flatten()
            .map(|name| Items::from(name.as_ref()))
            .collect();
        let remote = Items::from(remote.as_slice());
        finished(unsafe { crustacean_realm_load_survey(self.raw(), remote) })
            .map_ok(move |()| realm.surveyed())
            .boxed_local()
    }

    fn home(&self, index: usize) -> Home {
        shown(|context| unsafe { crustacean_realm_home(self.raw(), index, context, keep_home) })
    }

    fn relic(&self, index: usize) -> Relic {
        shown(|context| unsafe { crustacean_realm_relic(self.raw(), index, context, keep_relic) })
    }

    fn renew(&self) {
        unsafe { crustacean_realm_renew(self.raw()) };
    }

    fn load_tenants(&self) -> Operation<()> {
        finished(unsafe { crustacean_realm_load_tenants(self.raw()) })
    }

    fn found(&self) {
        unsafe { crustacean_realm_found(self.raw()) };
    }

    fn found_physical(&self, keys: &KeyRange, teams: &[Team], shard: u64) {
        let (keys, teams) = (Span::from(keys), raw_teams(teams));
        let teams = Items::from(teams.as_slice());
        unsafe { crustacean_realm_found_physical(self.raw(), keys, teams, shard) };
    }

    fn define(&self, keys: &KeyRange) {
        unsafe { crustacean_realm_define(self.raw(), Span::from(keys)) };
    }

    fn assign(&self, keys: &KeyRange, teams: &[Team]) {
        let teams = raw_teams(teams);
        let teams = Items::from(teams.as_slice());
        unsafe { crustacean_realm_assign(self.raw(), Span::from(keys), teams) };
    }

    fn track_again(&self, keys: &KeyRange) {
        unsafe { crustacean_realm_track_again(self.raw(), Span::from(keys)) };
    }

    fn relocate(&self, wish: Wish) {
        let (motive, cause) = (wish.motive as i32, wish.cause as i32);
        unsafe { crustacean_realm_relocate(self.raw(), Span::from(wish.keys), motive, cause) };
    }

    fn abandon(&self, index: usize) {
        unsafe { crustacean_realm_abandon(self.raw(), index) };
    }

    fn restore(&self, index: usize) {
        unsafe { crustacean_realm_restore(self.raw(), index) };
    }

    fn govern(&self) -> Operation<()> {
        finished(unsafe { crustacean_realm_govern(self.raw()) })
    }

    fn release_government(&self) {
        unsafe { crustacean_realm_release_government(self.raw()) };
    }

    fn withdraw_tracker(&self) {
        unsafe { crustacean_realm_withdraw_tracker(self.raw()) };
    }

    fn failed_server(&self) -> Option<Id> {
        let failed = unsafe { crustacean_realm_failed_server(self.raw()) };
        (failed != Id::NONE).then_some(failed)
    }

    fn heirs(&self, failed: Id) -> Vec<Id> {
        let mut heirs: Vec<Id> = Vec::new();
        let context = (&raw mut heirs).cast();
        unsafe { crustacean_realm_heirs(self.raw(), failed, context, keep_heir) };
        heirs
    }

    fn dissolve_teams(&self) {
        unsafe { crustacean_realm_dissolve_teams(self.raw()) };
    }

    fn clear_shards(&self) {
        unsafe { crustacean_realm_clear_shards(self.raw()) };
    }

    fn clear_shards_slowly(&self) -> Operation<()> {
        finished(unsafe { crustacean_realm_clear_shards_slowly(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_realm_reign(
    realm: *mut RawRealm,
    completion: RawCompletion,
) -> u64 {
    completion.run(reign(unsafe { FlowRealm::received(realm) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_realm_resume_shards(
    realm: *mut RawRealm,
    narration: Narration,
    completion: RawCompletion,
) -> u64 {
    let realm = unsafe { FlowRealm::received(realm) };
    let (survey, scale) = (Rc::new(realm.surveyed()), realm.scale());
    completion.run(resume_shards(realm, survey, scale, narration))
}
