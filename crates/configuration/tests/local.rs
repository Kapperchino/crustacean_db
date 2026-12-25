mod post;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_configuration::{
    dialect::Dialect,
    follower::Snapshot,
    key::ConfigKey,
    local::{Effect, LocalConfiguration, LocalRequest, Receipt, Replacement, Update, Workplace},
    mutation::{Change, Knob, Mutation, Versioned},
    path::ConfigPath,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{fault::Fault, promise::Promised, tasks::TaskId};
use futures::channel::mpsc::{UnboundedSender, unbounded};
use post::{
    arrivals, asked, knob, mutation,
    town::{Cabinet, Mood, Town, for_each_seed},
};

const CHANGED: Fault = Fault::genuine(ErrorCode::LOCAL_CONFIG_CHANGED);
const INVALID_VALUE: Fault = Fault::genuine(ErrorCode::INVALID_OPTION_VALUE);
const UNKNOWN: Fault = Fault::genuine(ErrorCode::INVALID_OPTION);
const ATOMIC: &str = "atomic";
const NAMES: [&str; 4] = [ATOMIC, "depth", "speed", "width"];
const CLASSES: [Option<&str>; 4] = [None, Some("rack"), Some("zone"), Some("elsewhere")];

type Panel = Rc<RefCell<BTreeMap<Bytes, Bytes>>>;

struct Flat {
    town: Town,
    cabinet: Cabinet,
    panel: Panel,
}

impl Dialect for Flat {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault> {
        Ok(Knob {
            text: document.clone(),
            document,
        })
    }
}

impl Workplace for Flat {
    type Host = Town;
    type Store = Cabinet;

    fn host(&self) -> &Town {
        &self.town
    }

    fn store(&self) -> &Cabinet {
        &self.cabinet
    }

    fn count(&self, _: Receipt) {}

    fn parse(&self, name: &Bytes, text: &Bytes) -> Result<Knob, Fault> {
        known(name)?;
        numeric(text)?;
        Ok(knob(String::from_utf8_lossy(text).into_owned()))
    }

    fn effect_of(&self, name: &Bytes) -> Effect {
        match name == ATOMIC {
            true => Effect::AfterRestart,
            false => Effect::Immediate,
        }
    }

    fn turn(&self, name: &Bytes, knob: &Knob) -> Result<(), Fault> {
        known(name).map_err(|_| INVALID_VALUE)?;
        numeric(&knob.text)?;
        self.panel
            .borrow_mut()
            .insert(name.clone(), knob.text.clone());
        Ok(())
    }

    fn reset_test_knobs(&self) {
        self.panel.borrow_mut().clear();
    }
}

fn known(name: &Bytes) -> Result<(), Fault> {
    NAMES
        .iter()
        .any(|known| name == known)
        .then_some(())
        .ok_or(UNKNOWN)
}

fn numeric(text: &Bytes) -> Result<(), Fault> {
    text.iter()
        .all(u8::is_ascii_digit)
        .then_some(())
        .ok_or(INVALID_VALUE)
}

fn text(content: &str) -> Bytes {
    Bytes::copy_from_slice(content.as_bytes())
}

fn key(class: Option<&str>, name: &str) -> ConfigKey {
    ConfigKey {
        class: class.map(text),
        knob: text(name),
    }
}

struct Home {
    town: Town,
    cabinet: Cabinet,
    panel: Panel,
    manual: BTreeMap<Bytes, Bytes>,
}

struct Residence {
    configuration: LocalConfiguration<Flat>,
    door: UnboundedSender<LocalRequest>,
    outcome: Promised<()>,
    task: TaskId,
}

impl Drop for Residence {
    fn drop(&mut self) {
        self.task.cancel();
    }
}

impl Home {
    fn built(town: &Town, manual: &[(&str, &str)]) -> Self {
        Self {
            town: town.clone(),
            cabinet: Cabinet::new(town.clone()),
            panel: Panel::default(),
            manual: manual
                .iter()
                .map(|(name, value)| (text(name), text(value)))
                .collect(),
        }
    }

    fn occupied(&self, path: &str) -> Residence {
        self.panel.borrow_mut().clear();
        let flat = Flat {
            town: self.town.clone(),
            cabinet: self.cabinet.clone(),
            panel: self.panel.clone(),
        };
        let path = ConfigPath::parse(&text(path), &self.town).expect("the path is valid");
        let configuration = LocalConfiguration::new(flat, path, self.manual.clone())
            .expect("manual overrides never fail");
        let (door, requests) = unbounded();
        let consuming = configuration.consume(arrivals(requests));
        let (ask, outcome) = asked(());
        let task = TaskId::detach(Box::pin(async move {
            match consuming.await {
                Ok(()) => ask.reply.answer(()),
                Err(fault) => ask.reply.refuse(fault),
            }
        }));
        self.settle();
        Residence {
            configuration,
            door,
            outcome,
            task,
        }
    }

    fn settle(&self) {
        use crustacean_runtime::host::Host;
        self.town.live_until(self.town.now() + 5.0);
    }

    fn value(&self, name: &str) -> Option<Bytes> {
        self.panel.borrow().get(name.as_bytes()).cloned()
    }

    fn update(
        &self,
        residence: &Residence,
        version: i64,
        mutations: &[Mutation],
    ) -> Option<Result<(), Fault>> {
        let (ask, answer) = asked(Update {
            mutations: mutations
                .iter()
                .map(|content| Versioned {
                    version: Version(version),
                    content: content.clone(),
                })
                .collect(),
            version: Version(version),
            restart_delay: 0.0,
        });
        drop(residence.door.unbounded_send(LocalRequest::Update(ask)));
        self.settle();
        answer.outcome()
    }

    fn replace(
        &self,
        residence: &Residence,
        version: i64,
        snapshot: &Snapshot,
    ) -> Option<Result<(), Fault>> {
        let (ask, answer) = asked(Replacement {
            snapshot: snapshot.clone(),
            version: Version(version),
            restart_delay: 0.5,
        });
        drop(residence.door.unbounded_send(LocalRequest::Replace(ask)));
        self.settle();
        answer.outcome()
    }
}

fn set(class: Option<&str>, name: &str, value: &str) -> Mutation {
    mutation(key(class, name), Change::Set(knob(value.to_owned())))
}

fn clear(class: Option<&str>, name: &str) -> Mutation {
    mutation(key(class, name), Change::Clear)
}

#[test]
fn a_path_is_split_like_upstream() {
    let town = Town::founded(1, Mood::Calm);
    let split = |path: &str| {
        ConfigPath::parse(&text(path), &town)
            .expect("the path is valid")
            .classes()
            .to_vec()
    };
    assert_eq!(split(""), Vec::<Bytes>::new());
    assert_eq!(split("a"), ["a"]);
    assert_eq!(split("a/b-1/"), ["a", "b-1"]);
    assert_eq!(split("/a//b"), ["", "a", "", "b"]);
    assert_eq!(split("a//"), ["a", ""]);
}

#[test]
fn an_invalid_path_is_refused() {
    let town = Town::founded(1, Mood::Calm);
    let refused = ConfigPath::parse(&text("#invalid_config_path"), &town);
    assert_eq!(refused, Err(Fault::genuine(ErrorCode::INVALID_CONFIG_PATH)));
}

#[test]
fn invalid_manual_overrides_are_ignored() {
    let town = Town::founded(1, Mood::Calm);
    let manual = [("nonsense", ""), ("depth", "not_an_int"), ("speed", "4")];
    let home = Home::built(&town, &manual);
    let _residence = home.occupied("rack");
    assert_eq!(home.value("speed"), Some(text("4")));
    assert_eq!(home.panel.borrow().len(), 1);
}

#[test]
fn invalid_global_overrides_are_ignored_and_invalid_specific_ones_fail() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[]);
    let residence = home.occupied("rack");
    let global = [set(None, "nonsense", "1"), set(None, "depth", "not_an_int")];
    assert_eq!(home.update(&residence, 1, &global), Some(Ok(())));
    assert!(home.panel.borrow().is_empty());
    let specific = [set(Some("rack"), "depth", "not_an_int")];
    home.update(&residence, 2, &specific);
    assert_eq!(residence.outcome.outcome(), Some(Err(INVALID_VALUE)));
}

#[test]
fn specific_classes_and_manual_overrides_win() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[("width", "9")]);
    let residence = home.occupied("rack/zone");
    let mutations = [
        set(None, "depth", "1"),
        set(Some("zone"), "depth", "3"),
        set(Some("rack"), "depth", "2"),
        set(Some("elsewhere"), "depth", "4"),
        set(None, "speed", "5"),
        set(Some("rack"), "width", "6"),
    ];
    assert_eq!(home.update(&residence, 1, &mutations), Some(Ok(())));
    let values = ["depth", "speed", "width"].map(|name| home.value(name));
    assert_eq!(values, ["3", "5", "9"].map(|value| Some(text(value))));
}

#[test]
fn an_atomic_change_needs_a_restart() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[]);
    let residence = home.occupied("rack");
    home.update(&residence, 1, &[set(None, ATOMIC, "1")]);
    assert_eq!(residence.outcome.outcome(), Some(Err(CHANGED)));
    assert_eq!(home.value(ATOMIC), None);
    drop(residence);
    let residence = home.occupied("rack");
    assert_eq!(home.value(ATOMIC), Some(text("1")));
    assert_eq!(residence.configuration.seen(), Version(1));
}

#[test]
fn a_new_path_forgets_the_stored_overrides_but_not_the_version() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[]);
    let residence = home.occupied("rack");
    home.update(&residence, 3, &[set(None, "depth", "1")]);
    drop(residence);
    let residence = home.occupied("zone");
    assert_eq!(home.value("depth"), None);
    assert_eq!(residence.configuration.seen(), Version(3));
}

#[test]
fn a_knob_missing_from_a_snapshot_stays_until_the_next_restart_as_upstream() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[]);
    let residence = home.occupied("rack");
    home.update(&residence, 1, &[set(None, "depth", "1")]);
    let snapshot = Snapshot(BTreeMap::from([(key(None, "speed"), knob("2".into()))]));
    assert_eq!(home.replace(&residence, 2, &snapshot), Some(Ok(())));
    assert_eq!(home.value("depth"), Some(text("1")));
    drop(residence);
    let _residence = home.occupied("rack");
    assert_eq!(home.value("depth"), None);
    assert_eq!(home.value("speed"), Some(text("2")));
}

#[test]
fn old_news_is_ignored() {
    let town = Town::founded(1, Mood::Calm);
    let home = Home::built(&town, &[]);
    let residence = home.occupied("rack");
    home.update(&residence, 5, &[set(None, "depth", "5")]);
    let snapshot = Snapshot(BTreeMap::from([(key(None, "depth"), knob("4".into()))]));
    assert_eq!(home.replace(&residence, 4, &snapshot), Some(Ok(())));
    assert_eq!(
        home.update(&residence, 5, &[set(None, "depth", "3")]),
        Some(Ok(()))
    );
    assert_eq!(home.value("depth"), Some(text("5")));
}

fn expected(model: &BTreeMap<ConfigKey, Bytes>, path: &[&str]) -> BTreeMap<Bytes, Bytes> {
    let classes = std::iter::once(None).chain(path.iter().map(|class| Some(text(class))));
    classes
        .flat_map(|class| {
            model
                .iter()
                .filter(move |(key, _)| key.class == class)
                .map(|(key, value)| (key.knob.clone(), value.clone()))
        })
        .collect()
}

fn check_history(seed: u64) {
    let town = Town::founded(seed, Mood::Calm);
    let home = Home::built(&town, &[]);
    let mut model = BTreeMap::new();
    let mut residence = home.occupied("rack/zone");
    (1..=60).for_each(|version| {
        let mutations: Vec<Mutation> = (0..1 + town.below(3))
            .map(|_| {
                let class = CLASSES[town.below(4) as usize];
                let name = NAMES[town.below(4) as usize];
                match town.one_in(3) {
                    true => clear(class, name),
                    false => set(class, name, &town.below(100).to_string()),
                }
            })
            .collect();
        let restarts = mutations.iter().any(|mutation| mutation.key.knob == ATOMIC);
        let answer = home.update(&residence, version, &mutations);
        assert_eq!(answer.is_some_and(|answer| answer.is_ok()), !restarts);
        mutations.into_iter().for_each(|mutation| {
            match mutation.change {
                Change::Set(knob) => model.insert(mutation.key, knob.text),
                Change::Clear => model.remove(&mutation.key),
            };
        });
        if restarts || town.one_in(5) {
            home.cabinet.crash();
            residence = home.occupied("rack/zone");
        }
        assert_eq!(residence.configuration.seen(), Version(version));
        assert_eq!(*home.panel.borrow(), expected(&model, &["rack", "zone"]));
    });
}

#[test]
fn the_knobs_follow_every_change_across_restarts() {
    for_each_seed(1..=100, check_history);
}
