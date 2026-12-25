use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
};

use crustacean_runtime::{event::Event, host::Host};

use crate::{
    class::{Fitness, ProcessClass, Role},
    locality::Label,
    refusal::Refusal,
    roles::{Sharing, Vacancy},
    scene::Scene,
    usage::Usage,
    worker::{Candidacy, Reach, Worker, WorkerId},
};

const SPREAD: i32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Office {
    Ratekeeper,
    DataDistributor,
    BlobManager,
    BlobMigrator,
    EncryptKeyProxy,
    ConsistencyScan,
}

struct Notice {
    kind: &'static CStr,
    id: &'static CStr,
}

impl Office {
    fn notice(self) -> Notice {
        let (kind, id) = match self {
            Self::Ratekeeper => (c"CCHaltRK", c"RKID"),
            Self::DataDistributor => (c"CCHaltDD", c"DDID"),
            Self::BlobManager => (c"CCHaltBM", c"BMID"),
            Self::BlobMigrator => (c"CCHaltMG", c"MGID"),
            Self::EncryptKeyProxy => (c"CCHaltEP", c"EPID"),
            Self::ConsistencyScan => (c"CCHaltCS", c"CSID"),
        };
        Notice { kind, id }
    }

    fn role(self) -> Role {
        match self {
            Self::Ratekeeper => Role::Ratekeeper,
            Self::DataDistributor => Role::DataDistributor,
            Self::BlobManager => Role::BlobManager,
            Self::BlobMigrator => Role::BlobMigrator,
            Self::EncryptKeyProxy => Role::EncryptKeyProxy,
            Self::ConsistencyScan => Role::ConsistencyScan,
        }
    }

    fn expected_role(self) -> Role {
        match self {
            Self::BlobMigrator => Role::BlobManager,
            _ => self.role(),
        }
    }

    fn follows_the_master(self) -> bool {
        self != Self::BlobMigrator
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Holder<'a> {
    pub process: Label<'a>,
    pub id: WorkerId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chair<'a> {
    pub office: Office,
    pub holder: Option<Holder<'a>>,
    pub recruit: Option<WorkerId>,
}

impl<'a> Chair<'a> {
    fn settled(&self) -> Option<Holder<'a>> {
        self.holder
            .filter(|holder| self.recruit.is_none_or(|recruit| recruit == holder.id))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Successor<'a> {
    process: Label<'a>,
    fitness: Fitness,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Misfit {
    id: WorkerId,
    candidacy: Candidacy,
    fitness: Fitness,
    best: Fitness,
}

impl Misfit {
    fn describe(&self, office: Office) -> Event {
        let Notice { kind, id } = office.notice();
        Event::info(kind)
            .detail(id, self.id.to_string())
            .detail(
                c"Excluded",
                i64::from(self.candidacy == Candidacy::Withdrawn),
            )
            .detail(c"Fitness", self.fitness as i64)
            .detail(c"BestFitness", self.best as i64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Condition<'a> {
    Unstable,
    Misplaced(Misfit),
    Healthy(Move<'a>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Move<'a> {
    from: Label<'a>,
    to: Label<'a>,
}

pub struct Cabinet<'s, 'a, H> {
    pub scene: &'s Scene<'a, H>,
    pub staff: Vec<Label<'a>>,
    pub chairs: Vec<Chair<'a>>,
}

impl<'a, H: Host> Cabinet<'_, 'a, H> {
    pub fn reshuffle(&self, mut replace: impl FnMut(Office)) -> Result<(), Refusal> {
        let staff = self.staff.iter().copied();
        let mut usage = staff.fold(self.scene.known_usage(), |mut usage, process| {
            usage.add(process, 1);
            usage
        });
        usage.amplify(SPREAD);
        let successors = self.chairs.iter().map(|chair| {
            let successor = self.successor(chair.office, &mut usage)?;
            Ok(self.condition(chair, successor))
        });
        let conditions = successors.collect::<Result<Vec<Condition>, Refusal>>()?;
        let moves: Option<Vec<Move>> = conditions
            .iter()
            .map(|condition| match condition {
                Condition::Healthy(proposal) => Some(*proposal),
                Condition::Unstable | Condition::Misplaced(_) => None,
            })
            .collect();
        match moves {
            Some(moves) => self.spread(&moves).into_iter().for_each(replace),
            None => {
                let chairs = self.chairs.iter().map(|chair| chair.office);
                chairs
                    .zip(conditions)
                    .for_each(|(office, condition)| match condition {
                        Condition::Misplaced(misfit) => {
                            self.scene.host.report(misfit.describe(office));
                            replace(office);
                        }
                        Condition::Unstable | Condition::Healthy(_) => {}
                    });
            }
        }
        Ok(())
    }

    fn successor(&self, office: Office, usage: &mut Usage<'a>) -> Result<Successor<'a>, Refusal> {
        let cluster = &self.scene.cluster;
        let vacancy = Vacancy {
            role: office.role(),
            data_center: cluster.controller.data_center,
            demand: Reach::Steady,
        };
        let sharing = Sharing::default();
        let recruiter = self.scene.roles();
        let lead = recruiter.recruit_lead(vacancy, Fitness::Never, usage, &sharing)?;
        let worker = match office.follows_the_master() && self.is_busy(lead.worker.process) {
            true => cluster.workforce.find(cluster.master),
            false => Some(lead.worker),
        };
        let successor = Successor {
            process: worker.and_then(|worker| worker.process),
            fitness: worker.map_or(
                ProcessClass::Unset.fitness(office.expected_role()),
                |worker| worker.configured_fitness(office.expected_role()),
            ),
        };
        usage.add(successor.process, 1);
        Ok(successor)
    }

    fn condition(&self, chair: &Chair<'a>, successor: Successor<'a>) -> Condition<'a> {
        let workforce = &self.scene.cluster.workforce;
        let incumbent = chair.settled().and_then(|holder| {
            let worker = workforce.find(holder.process)?;
            Some((holder.id, worker))
        });
        match incumbent {
            None => Condition::Unstable,
            Some((id, incumbent)) => {
                let misfit = Misfit {
                    id,
                    candidacy: incumbent.candidacy,
                    fitness: match incumbent.candidacy {
                        Candidacy::Eligible => incumbent.fitness(chair.office.role()),
                        Candidacy::Withdrawn => Fitness::Excluded,
                    },
                    best: successor.fitness,
                };
                match self.is_misplaced(misfit, incumbent, successor) {
                    true => Condition::Misplaced(misfit),
                    false => Condition::Healthy(Move {
                        from: incumbent.process,
                        to: successor.process,
                    }),
                }
            }
        }
    }

    fn is_misplaced(
        &self,
        Misfit { fitness, best, .. }: Misfit,
        incumbent: &Worker<'a>,
        successor: Successor<'a>,
    ) -> bool {
        let master = self.scene.cluster.master;
        let leaves_the_master = incumbent.process == master && successor.process != master;
        self.is_busy(incumbent.process) || best < fitness || (best == fitness && leaves_the_master)
    }

    fn is_busy(&self, process: Label<'a>) -> bool {
        let cluster = &self.scene.cluster;
        process != cluster.master
            && (self.staff.contains(&process) || process == cluster.controller.process)
    }

    fn spread(&self, moves: &[Move<'a>]) -> Option<Office> {
        let current = Crowding::of(moves.iter().map(|proposal| proposal.from));
        let proposed = Crowding::of(moves.iter().map(|proposal| proposal.to));
        let changes = moves
            .iter()
            .map(|proposal| proposed.at(proposal.to).cmp(&current.at(proposal.from)));
        let relieved: BTreeSet<Office> = self
            .chairs
            .iter()
            .zip(changes.clone())
            .filter(|(_, change)| change.is_lt())
            .map(|(chair, _)| chair.office)
            .collect();
        relieved
            .first()
            .copied()
            .filter(|_| changes.clone().all(|change| change.is_le()))
    }
}

struct Crowding<'a>(BTreeMap<Label<'a>, usize>);

impl<'a> Crowding<'a> {
    fn of(processes: impl Iterator<Item = Label<'a>>) -> Self {
        let present = processes.filter(|process| process.is_some());
        Self(present.fold(BTreeMap::new(), |mut counts, process| {
            *counts.entry(process).or_default() += 1;
            counts
        }))
    }

    fn at(&self, process: Label<'a>) -> usize {
        self.0.get(&process).copied().unwrap_or(0)
    }
}
