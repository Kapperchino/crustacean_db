use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
};

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::{Host, Setting},
};

use crate::{
    balance::{Seat, Team},
    chance::shuffle,
    class::{Fitness, Role},
    configuration::Replication,
    locality::{DATA_HALL, Label, Locality, Printable, ZONE, described},
    policy::Shape,
    rating::Rating,
    refusal::Refusal,
    scene::Scene,
    selection::Candidates,
    usage::Usage,
    worker::{Disk, Health, Reach, Standing, Tenure, Worker, WorkerId},
};

const UNLIMITED: i32 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Tier {
    fitness: Fitness,
    used: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ZoneGrade {
    tier: Tier,
    health: Health,
    tenure: Tenure,
    seat: Seat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FieldGrade {
    tier: Tier,
    tenure: Tenure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PoolGrade {
    tier: Tier,
    health: Health,
    seat: Seat,
}

type Graded<'s, 'a, G> = BTreeMap<G, Vec<&'s Worker<'a>>>;

#[derive(Clone, Debug)]
pub struct LogOrder<'o, 'a> {
    pub replication: &'o Replication,
    pub demand: Reach,
    pub data_centers: BTreeSet<Label<'a>>,
    pub passed_over: Vec<WorkerId>,
}

#[derive(Clone, Copy)]
enum Method {
    Complex { tolerance: Health },
    Simple,
    Deprecated,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Self::Complex { .. } => "complex",
            Self::Simple => "simple",
            Self::Deprecated => "deprecated",
        }
    }

    fn tolerance(self) -> Health {
        match self {
            Self::Complex { tolerance } => tolerance,
            Self::Simple | Self::Deprecated => Health::Degraded,
        }
    }
}

#[derive(Clone, Copy)]
enum Objection {
    PassedOver,
    Unreachable,
    Recovering,
    Excluded,
    Quarantined,
    Unfit,
    Elsewhere,
    Degraded,
}

impl Objection {
    fn severity(self) -> Severity {
        match self {
            Self::Unfit | Self::Elsewhere => Severity::Debug,
            _ => Severity::Info,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::PassedOver => "Worker is excluded",
            Self::Unreachable => "Worker is not available",
            Self::Recovering => "Worker disk file recovery unfinished",
            Self::Excluded => "Worker server is excluded from the cluster",
            Self::Quarantined => "Worker server is excluded from the cluster due to degradation",
            Self::Unfit => "Worker's fitness is NeverAssign",
            Self::Elsewhere => "Worker is not in the target DC",
            Self::Degraded => "Worker is degraded and not allowed",
        }
    }
}

impl<'a> LogOrder<'_, 'a> {
    fn objection(&self, worker: &Worker<'a>, tolerance: Health) -> Option<Objection> {
        let covers =
            self.data_centers.is_empty() || self.data_centers.contains(&worker.data_center());
        let objections = [
            (self.passed_over.contains(&worker.id), Objection::PassedOver),
            (!worker.is_reachable(self.demand), Objection::Unreachable),
            (worker.disk == Disk::Recovering, Objection::Recovering),
            (worker.standing == Standing::Excluded, Objection::Excluded),
            (
                worker.standing == Standing::Quarantined,
                Objection::Quarantined,
            ),
            (
                worker.fitness(Role::Log) == Fitness::Never,
                Objection::Unfit,
            ),
            (!covers, Objection::Elsewhere),
            (worker.health > tolerance, Objection::Degraded),
        ];
        objections
            .into_iter()
            .find_map(|(applies, objection)| applies.then_some(objection))
    }

    fn destinations(&self) -> String {
        let data_centers = self.data_centers.iter();
        data_centers
            .map(|data_center| Printable(*data_center).to_string())
            .collect::<Vec<String>>()
            .join(",")
    }
}

#[derive(Clone, Copy)]
struct Fields<'p> {
    attribute: &'p [u8],
    fields: usize,
    zones: usize,
    desired: usize,
}

#[derive(Default)]
struct Field<'s, 'a> {
    zones: BTreeSet<Label<'a>>,
    workers: Vec<&'s Worker<'a>>,
    count: usize,
    best: Option<(Tier, Seat)>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct FieldRank<'a> {
    best: Option<(Tier, Seat)>,
    count: usize,
    label: Label<'a>,
}

struct Crew<'s, 'a> {
    workers: Vec<&'s Worker<'a>>,
    usage: Usage<'a>,
}

impl<'s, 'a> Crew<'s, 'a> {
    fn hired(workers: Vec<&'s Worker<'a>>, usage: &Usage<'a>) -> Self {
        let mut usage = usage.clone();
        usage.employ(&workers);
        Self { workers, usage }
    }

    fn rating(&self, host: &impl Host) -> Rating {
        Rating::of(Role::Log, &self.workers, &self.usage, host)
    }

    fn health(&self) -> Health {
        let health = self.workers.iter().map(|worker| worker.health);
        health.max().unwrap_or(Health::Sound)
    }

    fn fewest_zones_per_field(&self, attribute: &[u8]) -> usize {
        let mut zones = BTreeSet::new();
        let mut fields: BTreeMap<Label, usize> = BTreeMap::new();
        self.workers
            .iter()
            .filter(|worker| zones.insert(worker.zone()))
            .for_each(|worker| {
                *fields.entry(worker.locality.label(attribute)).or_default() += 1;
            });
        fields.into_values().min().unwrap_or(usize::MAX)
    }
}

struct Shortlist<'s, 'a> {
    last: Tier,
    health: Health,
    seat: Seat,
    pool: Vec<&'s Worker<'a>>,
}

pub struct LogRecruiter<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'c, 'a, H: Host> LogRecruiter<'c, 'a, H> {
    pub fn recruit(
        &self,
        order: &LogOrder<'_, 'a>,
        usage: &mut Usage<'a>,
    ) -> Result<Vec<&'c Worker<'a>>, Refusal> {
        let Replication {
            policy, required, ..
        } = order.replication;
        let crew = match policy.shape() {
            Shape::AcrossZones(zones) if zones != *required => Err(Refusal::contradiction(
                "the policy asks for the required zones",
            ))?,
            Shape::AcrossFields {
                attribute,
                fields,
                zones,
            } => {
                let demand = Fields {
                    attribute,
                    fields,
                    zones,
                    desired: order.replication.desired().max(fields * zones),
                };
                let crew = self.recruit_across_fields(order, demand, usage)?;
                self.recheck(order, usage, &crew, |reference| {
                    reference.fewest_zones_per_field(attribute) > 1
                })?;
                crew
            }
            Shape::Anywhere | Shape::AcrossZones(_) => {
                let crew = self.recruit_across_zones(order, usage)?;
                self.recheck(order, usage, &crew, |_| true)?;
                crew
            }
            Shape::Irregular => {
                let severity = match self.scene.host.setting() {
                    Setting::Simulated => Severity::Error,
                    Setting::Real => Severity::Alarm,
                };
                let event = Event::new(severity, c"PolicyEngineNotOptimized");
                self.scene.host.report(event.by(Reporter::Nobody));
                self.recruit_by_policy(order, usage)?
            }
        };
        *usage = crew.usage;
        Ok(crew.workers)
    }

    fn recheck(
        &self,
        order: &LogOrder<'_, 'a>,
        usage: &Usage<'a>,
        crew: &Crew<'_, 'a>,
        is_comparable: impl FnOnce(&Crew<'_, 'a>) -> bool,
    ) -> Result<(), Refusal> {
        match self.scene.host.setting() {
            Setting::Real => Ok(()),
            Setting::Simulated => {
                let reference = self
                    .recruit_by_policy(order, usage)
                    .map_err(|_| Refusal::contradiction("logs can also be chosen by policy"))?;
                let rating = crew.rating(&self.scene.host);
                let expected = Rating {
                    health: rating.health,
                    ..reference.rating(&self.scene.host)
                };
                match expected.is_better_than(&rating) && is_comparable(&reference) {
                    false => Ok(()),
                    true => {
                        self.report_interfaces(c"TestTLogs", &reference);
                        self.report_interfaces(c"RealTLogs", crew);
                        self.scene.host.report(
                            Event::info(c"FitnessCompare")
                                .by(Reporter::Nobody)
                                .detail(c"TestF", expected.to_string())
                                .detail(c"RealF", rating.to_string()),
                        );
                        Err(Refusal::contradiction(
                            "the logs are as fit as those chosen by policy",
                        ))
                    }
                }
            }
        }
    }

    fn report_interfaces(&self, kind: &'static CStr, crew: &Crew<'_, 'a>) {
        crew.workers.iter().for_each(|worker| {
            let event = Event::info(kind).by(Reporter::Nobody);
            let address = worker.contact.primary.to_string();
            self.scene.host.report(event.detail(c"Interf", address));
        });
    }

    fn admits(&self, order: &LogOrder<'_, 'a>, method: Method, worker: &Worker<'a>) -> bool {
        let objection = order.objection(worker, method.tolerance());
        let fitness = worker.fitness(Role::Log);
        objection
            .iter()
            .filter(|_| matches!(fitness, Fitness::Best | Fitness::Good | Fitness::Never))
            .for_each(|objection| {
                let event = Event::new(objection.severity(), c"GetTLogTeamWorkerUnavailable");
                self.scene.host.mention(event, |event| {
                    event
                        .detail(c"TLogRecruitMethod", method.name())
                        .detail(c"Reason", objection.reason())
                        .detail(c"WorkerID", worker.id.to_string())
                        .detail(c"WorkerDC", worker.data_center())
                        .detail(c"Address", worker.contact.to_string())
                        .detail(c"Fitness", fitness as i64)
                        .detail(c"RecruitmentDcIds", order.destinations())
                });
            });
        objection.is_none()
    }

    fn graded<G: Ord>(
        &self,
        order: &LogOrder<'_, 'a>,
        method: Method,
        grade: impl Fn(&Worker<'a>) -> G,
    ) -> Graded<'c, 'a, G> {
        self.scene
            .cluster
            .workforce
            .iter()
            .filter(|worker| self.admits(order, method, worker))
            .fold(Graded::new(), |mut graded, worker| {
                graded.entry(grade(worker)).or_default().push(worker);
                graded
            })
    }

    fn recruit_across_zones(
        &self,
        order: &LogOrder<'_, 'a>,
        usage: &Usage<'a>,
    ) -> Result<Crew<'c, 'a>, Refusal> {
        let Replication { required, .. } = *order.replication;
        let mut graded = self.graded(order, Method::Simple, |worker| ZoneGrade {
            tier: discounted_tier(worker, usage),
            health: worker.health,
            tenure: worker.tenure,
            seat: Seat::of(worker, self.scene.cluster.controller.data_center),
        });
        let mut team = Team::of_at_most(order.replication.desired());
        let mut zones = BTreeSet::new();
        let mut last = None;
        let mut grades = graded.iter_mut();
        while team.len() < required
            && let Some((grade, workers)) = grades.next()
        {
            shuffle(&self.scene.host, workers);
            workers.iter().for_each(|worker| {
                if team.len() < required && zones.insert(worker.zone()) {
                    team.seat(worker);
                }
            });
            last = Some(grade.tier);
        }
        let last = last
            .filter(|_| team.len() >= required)
            .ok_or(Refusal::NoMoreServers)?;
        graded
            .iter()
            .filter(|(grade, _)| grade.tier <= last)
            .for_each(
                |(_, workers)| match (team.is_full(), team.has_room_for(workers.len())) {
                    (true, _) => {}
                    (false, true) => workers.iter().for_each(|worker| team.seat(worker)),
                    (false, false) => team.fill_least_used_zones(workers),
                },
            );
        Ok(Crew::hired(team.members(), usage))
    }

    fn recruit_across_fields(
        &self,
        order: &LogOrder<'_, 'a>,
        demand: Fields,
        usage: &Usage<'a>,
    ) -> Result<Crew<'c, 'a>, Refusal> {
        let lenient = self.fill_fields(order, demand, usage, Health::Degraded)?;
        match lenient.health() {
            Health::Sound => Ok(lenient),
            Health::Degraded => match self.fill_fields(order, demand, usage, Health::Sound) {
                Ok(strict) => {
                    let [first, second] =
                        [&lenient, &strict].map(|crew| crew.rating(&self.scene.host));
                    match first.is_better_than(&second) {
                        true => Ok(lenient),
                        false => Ok(strict),
                    }
                }
                Err(Refusal::NoMoreServers) => Ok(lenient),
                Err(refusal) => Err(refusal),
            },
        }
    }

    fn fill_fields(
        &self,
        order: &LogOrder<'_, 'a>,
        demand: Fields,
        usage: &Usage<'a>,
        tolerance: Health,
    ) -> Result<Crew<'c, 'a>, Refusal> {
        let controller = self.scene.cluster.controller.data_center;
        let grade = |worker: &Worker<'a>| FieldGrade {
            tier: Tier {
                fitness: worker.fitness(Role::Log),
                used: usage.of(worker.process),
            },
            tenure: worker.tenure,
        };
        let mut graded = self.graded(order, Method::Complex { tolerance }, grade);
        let mut fields: BTreeMap<Label, Field> = BTreeMap::new();
        let mut qualified: BTreeSet<Label> = BTreeSet::new();
        let mut last = Tier {
            fitness: Fitness::Never,
            used: UNLIMITED,
        };
        let mut useful = true;
        let mut grades = graded.iter_mut();
        while useful && let Some((grade, workers)) = grades.next() {
            shuffle(&self.scene.host, workers);
            useful = grade.tier <= last;
            workers.iter().filter(|_| useful).for_each(|worker| {
                let label = worker.locality.label(demand.attribute);
                let field = fields.entry(label).or_default();
                field.count += 1;
                field
                    .best
                    .get_or_insert((grade.tier, Seat::of(worker, controller)));
                if field.zones.insert(worker.zone()) {
                    field.workers.push(worker);
                }
                if field.zones.len() >= demand.zones {
                    qualified.insert(label);
                }
            });
            if useful && qualified.len() >= demand.fields {
                last = grade.tier;
            }
        }
        let qualified = Some(qualified)
            .filter(|qualified| qualified.len() >= demand.fields)
            .ok_or(Refusal::NoMoreServers)?;
        let chosen = choose_fields(qualified, &fields, demand);
        let mut team = Team::of_at_most(demand.desired);
        chosen
            .iter()
            .flat_map(|label| &fields[label].workers[..demand.zones])
            .for_each(|worker| team.seat(worker));
        graded
            .iter()
            .filter(|(grade, _)| grade.tier <= last)
            .for_each(
                |(_, workers)| match (team.is_full(), team.has_room_for(workers.len())) {
                    (true, _) => {}
                    (false, true) => workers
                        .iter()
                        .filter(|worker| chosen.contains(&worker.locality.label(demand.attribute)))
                        .for_each(|worker| team.seat(worker)),
                    (false, false) => {
                        team.fill_least_used_fields(demand.attribute, workers, controller);
                    }
                },
            );
        Ok(Crew::hired(team.members(), usage))
    }

    fn recruit_by_policy(
        &self,
        order: &LogOrder<'_, 'a>,
        usage: &Usage<'a>,
    ) -> Result<Crew<'c, 'a>, Refusal> {
        let Replication {
            required, policy, ..
        } = order.replication;
        let desired = order.replication.desired();
        let satisfies =
            |pool: &[&Worker], size: usize| pool.len() >= size && policy.accepts(&localities(pool));
        let graded = self.graded(order, Method::Deprecated, |worker| PoolGrade {
            tier: discounted_tier(worker, usage),
            health: worker.health,
            seat: Seat::of(worker, self.scene.cluster.controller.data_center),
        });
        let mut last = Tier {
            fitness: Fitness::Best,
            used: 0,
        };
        let mut pool: Vec<&Worker> = Vec::new();
        let mut health = Health::Sound;
        let mut seat = Seat::Elsewhere;
        let mut complete = false;
        let mut grades = graded.iter();
        while !complete && let Some((grade, workers)) = grades.next() {
            let worse = grade.tier.fitness > last.fitness || grade.tier.used > last.used;
            complete = worse && satisfies(&pool, *required);
            if !complete {
                last = match worse {
                    true => grade.tier,
                    false => last,
                };
                health = health.max(grade.health);
                seat = seat.max(grade.seat);
                pool.extend(workers);
            }
        }
        let pool = Some(pool)
            .filter(|pool| complete || satisfies(pool, *required))
            .ok_or(Refusal::NoMoreServers)?;
        match pool.len() <= desired {
            true => Ok(Crew::hired(pool, usage)),
            false => {
                let limited = |health: Health, seat: Seat| {
                    let within = graded.iter().filter(|(grade, _)| {
                        grade.tier <= last && grade.health <= health && grade.seat <= seat
                    });
                    within
                        .flat_map(|(_, workers)| workers.iter().copied())
                        .collect::<Vec<&Worker>>()
                };
                let sound = limited(Health::Sound, Seat::WithController);
                let health = match satisfies(&sound, desired) {
                    true => Health::Sound,
                    false => health,
                };
                let elsewhere = limited(health, Seat::Elsewhere);
                let seat = match satisfies(&elsewhere, desired) {
                    true => Seat::Elsewhere,
                    false => seat,
                };
                let pool = limited(health, seat);
                match pool.len() == desired {
                    true => Ok(Crew::hired(pool, usage)),
                    false => {
                        let shortlist = Shortlist {
                            last,
                            health,
                            seat,
                            pool,
                        };
                        self.pick_diverse(order.replication, &shortlist, usage)
                    }
                }
            }
        }
    }

    fn pick_diverse(
        &self,
        replication: &Replication,
        shortlist: &Shortlist<'c, 'a>,
        usage: &Usage<'a>,
    ) -> Result<Crew<'c, 'a>, Refusal> {
        let policy = &replication.policy;
        let desired = replication.desired();
        let mut candidates = Candidates::default();
        shortlist
            .pool
            .iter()
            .for_each(|worker| candidates.add(*worker, &worker.locality));
        let workers = candidates.select_diverse(
            policy,
            desired,
            self.scene.expectations.effort,
            &self.scene.host,
        )?;
        let chosen = localities(&workers);
        let event = Event::info(c"GetTLogTeamDone").by(Reporter::Nobody);
        self.scene.host.mention(event, |event| {
            event
                .detail(c"Policy", policy.to_string())
                .detail(c"Results", workers.len())
                .detail(c"Processes", shortlist.pool.len())
                .detail(c"Workers", self.scene.cluster.workforce.iter().count())
                .detail(c"Required", replication.required)
                .detail(c"Desired", desired)
                .detail(c"Fitness", shortlist.last.fitness as i64)
                .detail(c"Used", i64::from(shortlist.last.used))
                .detail(
                    c"AddingDegraded",
                    i64::from(shortlist.health == Health::Degraded),
                )
                .detail(c"InCCDC", i64::from(shortlist.seat == Seat::WithController))
                .detail(c"BestCount", workers.len())
                .detail(c"BestZones", described(&chosen, ZONE).as_slice())
                .detail(c"BestDataHalls", described(&chosen, DATA_HALL).as_slice())
        });
        Ok(Crew::hired(workers, usage))
    }
}

fn discounted_tier(worker: &Worker, usage: &Usage) -> Tier {
    let fitness = worker.fitness(Role::Log);
    Tier {
        fitness: match worker.health {
            Health::Sound => fitness,
            Health::Degraded => fitness.max(Fitness::Good),
        },
        used: usage.of(worker.process),
    }
}

fn choose_fields<'a>(
    qualified: BTreeSet<Label<'a>>,
    fields: &BTreeMap<Label<'a>, Field<'_, 'a>>,
    demand: Fields,
) -> BTreeSet<Label<'a>> {
    match qualified.len() * demand.zones > demand.desired {
        false => qualified,
        true => {
            let mut ranked: Vec<FieldRank> = qualified
                .into_iter()
                .map(|label| FieldRank {
                    best: fields[&label].best,
                    count: fields[&label].count,
                    label,
                })
                .collect();
            ranked.sort_unstable();
            best_fields(&ranked, demand)
        }
    }
}

fn best_fields<'a>(ranked: &[FieldRank<'a>], demand: Fields) -> BTreeSet<Label<'a>> {
    let total = demand.desired / demand.zones;
    let mut workers = 0;
    let mut chosen = BTreeSet::new();
    ranked.iter().enumerate().for_each(|(index, field)| {
        let is_last = chosen.len() + 1 == total;
        let substitute = ranked[index + 1..]
            .iter()
            .filter(|_| is_last && workers + field.count < demand.desired)
            .find(|other| workers + other.count >= demand.desired);
        chosen.extend(substitute.map(|other| other.label));
        if chosen.len() < total {
            workers += field.count;
            chosen.insert(field.label);
        }
    });
    chosen
}

fn localities<'s, 'a>(workers: &[&'s Worker<'a>]) -> Vec<&'s Locality<'a>> {
    workers.iter().map(|worker| &worker.locality).collect()
}
