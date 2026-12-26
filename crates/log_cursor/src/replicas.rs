use std::{cell::Cell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use futures::FutureExt;

use crate::{
    cursor::{Cursor, Shared},
    launched::{First, Launched, Underway, first, first_of},
    message::{Message, Page},
    network::{Eagerness, Emptiness, Identity, LogNetwork, Settings},
    position::{LogVersion, Position},
    reader::{Known, Protocol},
    server::{Manner, ServerCursor, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Seat {
    group: usize,
    server: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrangement {
    Flat,
    Layered,
}

pub trait Policy {
    fn is_satisfied_by(&self, servers: &[usize]) -> bool;
}

struct Group<P> {
    cursors: Vec<Shared<P>>,
    read_quorum: usize,
    replication: usize,
    policy: Option<Rc<dyn Policy>>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Standing {
    version: LogVersion,
    server: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    Quorum,
    Policy,
}

#[derive(Clone, Copy)]
enum Agreement {
    Overshot,
    Reached,
}

#[derive(Clone, Copy)]
enum Reach {
    Home,
    Abroad,
}

#[derive(Clone, Copy)]
struct Choice {
    seat: Seat,
    position: Position,
    floor: Option<LogVersion>,
    reach: Reach,
}

enum Plan<'a, P> {
    Favourite(&'a Shared<P>),
    Home,
    Everyone,
}

struct Panel<P> {
    groups: Vec<Group<P>>,
    home: usize,
    favourite: Option<usize>,
    arrangement: Arrangement,
    choice: Cell<Choice>,
}

pub struct ReplicaCursor<N: LogNetwork> {
    more: Underway,
    panel: Rc<Panel<N::Page>>,
    network: N,
}

struct Layout<P> {
    groups: Vec<Group<P>>,
    home: usize,
    favourite: Option<usize>,
    arrangement: Arrangement,
}

pub struct Team<S> {
    pub servers: Vec<S>,
    pub read_quorum: usize,
    pub replication: usize,
    pub policy: Option<Rc<dyn Policy>>,
}

pub struct Fleet<S> {
    pub teams: Vec<Team<S>>,
    pub home: usize,
    pub favourite: Option<usize>,
    pub arrangement: Arrangement,
}

impl<P: Page> Group<P> {
    fn new(
        cursors: Vec<Shared<P>>,
        read_quorum: usize,
        replication: usize,
        policy: Option<Rc<dyn Policy>>,
    ) -> Self {
        Self {
            cursors,
            read_quorum,
            replication,
            policy,
        }
    }

    fn snapshot(&self) -> Self {
        Self::new(
            self.cursors
                .iter()
                .map(|cursor| cursor.snapshot())
                .collect(),
            self.read_quorum,
            self.replication,
            self.policy.clone(),
        )
    }

    fn supports(&self, method: Method) -> bool {
        method == Method::Quorum || self.policy.is_some()
    }

    fn target(&self, method: Method) -> Option<LogVersion> {
        let mut standings: Vec<Standing> = self
            .cursors
            .iter()
            .enumerate()
            .map(|(server, cursor)| Standing {
                version: cursor.position().version(),
                server,
            })
            .collect();
        match method {
            Method::Quorum => {
                let place = standings.len() - self.read_quorum;
                let (_, standing, _) = standings.select_nth_unstable(place);
                Some(standing.version)
            }
            Method::Policy => {
                standings.sort_unstable();
                let servers: Vec<usize> =
                    standings.iter().map(|standing| standing.server).collect();
                (self.replication.max(1)..=servers.len())
                    .find(|count| self.is_satisfied_by(&servers[..*count]))
                    .map(|count| standings[count - 1].version)
            }
        }
    }

    fn is_satisfied_by(&self, servers: &[usize]) -> bool {
        self.policy
            .as_ref()
            .is_some_and(|policy| policy.is_satisfied_by(servers))
    }

    fn is_viable(&self, reached: LogVersion) -> bool {
        let unavailable: Vec<usize> = self
            .cursors
            .iter()
            .enumerate()
            .filter(|(_, cursor)| !cursor.is_active() && cursor.position().version() <= reached)
            .map(|(server, _)| server)
            .collect();
        unavailable.len() < self.replication || !self.is_satisfied_by(&unavailable)
    }
}

impl<P> Drop for Group<P> {
    fn drop(&mut self) {
        while self.cursors.pop().is_some() {}
    }
}

impl<P: Page> Panel<P> {
    fn cursors(&self) -> impl Iterator<Item = &Shared<P>> {
        self.groups.iter().flat_map(|group| &group.cursors)
    }

    fn favourite(&self) -> Option<&Shared<P>> {
        self.favourite
            .map(|server| &self.groups[self.home].cursors[server])
    }

    fn current(&self) -> &Shared<P> {
        let seat = self.choice.get().seat;
        &self.groups[seat.group].cursors[seat.server]
    }

    fn position(&self) -> Position {
        self.choice.get().position
    }

    fn place(&self, position: Position) {
        self.choice.set(Choice {
            position,
            ..self.choice.get()
        });
    }

    fn seat(&self, seat: Seat) {
        self.choice.set(Choice {
            seat,
            position: Position::Message(self.position().version()),
            ..self.choice.get()
        });
    }

    fn reach(&self, reach: Reach) {
        self.choice.set(Choice {
            reach,
            ..self.choice.get()
        });
    }

    fn advance_all_to(&self, target: LogVersion) {
        self.cursors().for_each(|cursor| cursor.advance_to(target));
    }

    fn settle(&self) {
        let favourite = self.favourite();
        if let (Some(favourite), Some(floor)) = (favourite, self.choice.get().floor) {
            favourite.advance_to(floor);
        }
        match favourite.map(|favourite| favourite.position()) {
            Some(Position::Message(version)) => {
                self.place(Position::Message(version));
                self.seat(Seat {
                    group: self.home,
                    server: self.favourite.unwrap_or_default(),
                });
                self.advance_all_to(version);
            }
            Some(Position::Clear(version)) => {
                self.advance_all_to(version);
                self.consult();
            }
            None => self.consult(),
        }
    }

    fn consult(&self) {
        self.place(Position::Clear(self.position().version()));
        let found = [Method::Quorum, Method::Policy]
            .into_iter()
            .find_map(|method| {
                self.consulted_groups()
                    .filter(|group| self.groups[*group].supports(method))
                    .find_map(|group| self.look(group, method))
            });
        if let Some(seat) = found {
            self.seat(seat);
        }
    }

    fn consulted_groups(&self) -> impl Iterator<Item = usize> {
        let (home, reach) = (self.home, self.choice.get().reach);
        (0..self.groups.len()).filter(move |group| match reach {
            Reach::Home => *group == home,
            Reach::Abroad => *group != home,
        })
    }

    fn look(&self, group: usize, method: Method) -> Option<Seat> {
        let mut agreement = Agreement::Overshot;
        while let Agreement::Overshot = agreement {
            agreement = self.converge(&self.groups[group], method);
        }
        let expected = Position::Message(self.position().version());
        self.groups[group]
            .cursors
            .iter()
            .position(|cursor| cursor.position() == expected)
            .map(|server| Seat { group, server })
    }

    fn converge(&self, group: &Group<P>, method: Method) -> Agreement {
        if let Some(floor) = self.choice.get().floor {
            group
                .cursors
                .iter()
                .for_each(|cursor| cursor.advance_to(floor));
        }
        let target = group.target(method).unwrap_or(self.position().version());
        self.place(Position::Clear(target));
        let overshooting = self
            .cursors()
            .filter(|cursor| {
                let start = cursor.position().version();
                cursor.advance_to(target);
                start <= target && target < cursor.position().version()
            })
            .count();
        match overshooting {
            0 => Agreement::Reached,
            _ => Agreement::Overshot,
        }
    }

    fn advance(&self) {
        self.choice.set(Choice {
            floor: Some(self.position().version().successor()),
            ..self.choice.get()
        });
        self.current().advance();
        self.settle();
        let position = self.position();
        assert!(
            position.has_message() || position.version().sub == 0,
            "a cursor pauses only between versions"
        );
    }

    fn advance_to(&self, target: LogVersion) {
        let moved = self
            .cursors()
            .filter(|cursor| cursor.position().version() < target)
            .inspect(|cursor| cursor.advance_to(target))
            .count();
        if moved > 0 {
            self.settle();
        }
    }

    fn refresh(&self) {
        self.settle();
        if let (Position::Clear(_), Some(floor)) = (self.position(), self.choice.get().floor) {
            self.advance_to(floor);
            assert!(
                !self.position().has_message(),
                "a settled cursor has no message before its floor"
            );
        }
    }

    async fn gather(
        self: Rc<Self>,
        start: LogVersion,
        priority: Priority,
    ) -> Result<((), Vigil), Fault> {
        let mut vigil = Vigil::default();
        while !self.position().has_moved_past(start) {
            drop(std::mem::take(&mut vigil));
            vigil = self.gather_once(start, priority).await?;
        }
        Ok(((), vigil))
    }

    async fn gather_once(&self, start: LogVersion, priority: Priority) -> Result<Vigil, Fault> {
        let mut vigil = Vigil::default();
        match self.plan() {
            Plan::Favourite(favourite) => {
                assert!(
                    !favourite.position().has_message(),
                    "a favourite with a message is already chosen"
                );
                self.watch(favourite.more(priority), favourite).await?;
                self.reach(Reach::Home);
                self.settle();
            }
            Plan::Home => {
                self.return_home();
                if !self.position().has_moved_past(start) {
                    vigil = self.gather_home(priority).await?;
                    self.settle();
                }
            }
            Plan::Everyone => {
                let waiting: Vec<Operation<()>> = self
                    .cursors()
                    .filter(|cursor| !cursor.position().has_message())
                    .map(|cursor| cursor.more(priority).boxed_local())
                    .collect();
                first(waiting).await?;
                self.reach(Reach::Abroad);
                self.settle();
            }
        }
        Ok(vigil)
    }

    fn plan(&self) -> Plan<'_, P> {
        let favourite = self.favourite().filter(|favourite| favourite.is_active());
        match (favourite, self.arrangement) {
            (Some(favourite), _) => Plan::Favourite(favourite),
            (None, Arrangement::Flat) => Plan::Home,
            (None, Arrangement::Layered) => {
                let is_viable = self.groups[self.home].is_viable(self.position().version());
                match is_viable || self.groups.len() == 1 {
                    true => Plan::Home,
                    false => Plan::Everyone,
                }
            }
        }
    }

    fn return_home(&self) {
        if let Reach::Abroad = self.choice.get().reach {
            self.reach(Reach::Home);
            self.settle();
        }
    }

    async fn watch(&self, more: Launched<()>, cursor: &Shared<P>) -> Result<(), Fault> {
        let failure = cursor.failure();
        first(vec![more.boxed_local(), failure.promised().boxed_local()]).await
    }

    async fn gather_home(&self, priority: Priority) -> Result<Vigil, Fault> {
        let mut failures = Vec::new();
        let mut waiting = Vec::new();
        self.groups[self.home]
            .cursors
            .iter()
            .filter(|cursor| !cursor.position().has_message())
            .for_each(|cursor| {
                waiting.push(cursor.more(priority).boxed_local());
                if self.arrangement == Arrangement::Layered && cursor.is_active() {
                    let failure = cursor.failure();
                    waiting.push(failure.promised().boxed_local());
                    failures.push(failure);
                }
            });
        let First { unfinished, .. } = first_of(waiting).await?;
        Ok(match unfinished.is_empty() {
            true => Vigil::default(),
            false => Vigil(failures),
        })
    }
}

#[derive(Default)]
struct Vigil(Vec<Launched<()>>);

impl Drop for Vigil {
    fn drop(&mut self) {
        while self.0.pop().is_some() {}
    }
}

impl<N: LogNetwork> Drop for ReplicaCursor<N> {
    fn drop(&mut self) {
        self.more.give_up();
        let cursors: Vec<&Shared<N::Page>> = self.panel.cursors().collect();
        cursors
            .into_iter()
            .rev()
            .filter(|cursor| Rc::strong_count(cursor) == 1)
            .for_each(|cursor| cursor.release());
    }
}

impl<P> Drop for Panel<P> {
    fn drop(&mut self) {
        while self.groups.pop().is_some() {}
    }
}

impl<N: LogNetwork> ReplicaCursor<N> {
    pub fn open(
        network: N,
        settings: &Rc<Settings>,
        fleet: Fleet<N::Server>,
        stretch: Stretch,
        eagerness: Eagerness,
    ) -> Rc<Self> {
        let _identity = network.random_identity();
        let manner = Manner {
            emptiness: match (fleet.arrangement, fleet.favourite) {
                (Arrangement::Flat, None) => Emptiness::Awaited,
                (Arrangement::Flat, Some(_)) | (Arrangement::Layered, _) => Emptiness::Reported,
            },
            eagerness,
        };
        let open = |server| -> Shared<N::Page> {
            ServerCursor::new(network.clone(), server, settings.clone(), stretch, manner)
        };
        let layout = Layout {
            groups: fleet
                .teams
                .into_iter()
                .map(|team| {
                    Group::new(
                        team.servers.into_iter().map(open).collect(),
                        team.read_quorum,
                        team.replication,
                        team.policy,
                    )
                })
                .collect(),
            home: fleet.home,
            favourite: fleet.favourite,
            arrangement: fleet.arrangement,
        };
        Self::new(network, layout, stretch.begin)
    }

    fn new(network: N, layout: Layout<N::Page>, begin: Version) -> Rc<Self> {
        let choice = Choice {
            seat: Seat {
                group: layout.home,
                server: 0,
            },
            position: Position::Clear(LogVersion::start_of(begin)),
            floor: None,
            reach: Reach::Home,
        };
        Self::placed(network, layout, choice)
    }

    fn placed(network: N, layout: Layout<N::Page>, choice: Choice) -> Rc<Self> {
        Rc::new(Self {
            more: Underway::default(),
            panel: Rc::new(Panel {
                groups: layout.groups,
                home: layout.home,
                favourite: layout.favourite,
                arrangement: layout.arrangement,
                choice: Cell::new(choice),
            }),
            network,
        })
    }
}

impl<N: LogNetwork> Cursor<N::Page> for ReplicaCursor<N> {
    fn position(&self) -> Position {
        self.panel.position()
    }

    fn message(&self) -> Option<Message<N::Page>> {
        match self.position() {
            Position::Message(_) => self.panel.current().message(),
            Position::Clear(_) => None,
        }
    }

    fn protocol(&self) -> Protocol {
        self.panel.current().protocol()
    }

    fn set_protocol(&self, protocol: Protocol) {
        self.panel
            .cursors()
            .filter(|cursor| cursor.position().has_message())
            .for_each(|cursor| cursor.set_protocol(protocol));
    }

    fn advance(&self) {
        self.panel.advance();
    }

    fn advance_to(&self, target: LogVersion) {
        self.panel.advance_to(target);
    }

    fn more(&self, priority: Priority) -> Launched<()> {
        self.more.pending().unwrap_or_else(|| {
            let start = self.position().version();
            self.panel.refresh();
            match self.position().has_moved_past(start) {
                true => Launched::settled(Ok(())),
                false => {
                    let gathering = self.panel.clone().gather(start, priority);
                    self.more.replace(Launched::holding(gathering))
                }
            }
        })
    }

    fn failure(&self) -> Launched<()> {
        unreachable!("only single servers fail")
    }

    fn is_active(&self) -> bool {
        unreachable!("only single servers are active")
    }

    fn is_exhausted(&self) -> bool {
        self.panel.current().is_exhausted()
    }

    fn popped(&self) -> Version {
        self.panel
            .cursors()
            .map(|cursor| cursor.popped())
            .max()
            .unwrap_or_default()
            .max(Version(0))
    }

    fn known(&self) -> Known {
        Known {
            latest: Version(0),
            committed: self.panel.current().known().committed,
        }
    }

    fn preferred_server(&self) -> Option<Identity> {
        self.panel
            .favourite()
            .and_then(|cursor| cursor.preferred_server())
    }

    fn current_server(&self) -> Option<Identity> {
        self.panel.current().preferred_server()
    }

    fn snapshot(&self) -> Shared<N::Page> {
        let panel = &self.panel;
        let layout = Layout {
            groups: panel.groups.iter().map(Group::snapshot).collect(),
            home: panel.home,
            favourite: panel.favourite,
            arrangement: panel.arrangement,
        };
        let _identity = self.network.random_identity();
        let choice = Choice {
            seat: Seat {
                group: panel.home,
                server: 0,
            },
            position: Position::Clear(self.position().version()),
            ..panel.choice.get()
        };
        let snapshot = Self::placed(self.network.clone(), layout, choice);
        snapshot.panel.settle();
        snapshot
    }
}
