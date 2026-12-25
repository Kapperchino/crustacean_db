use std::{cmp::Ordering, collections::BTreeMap};

use crustacean_runtime::host::Host;

use crate::{
    chance::{index_below, shuffle},
    class::{Fitness, Role},
    configuration::Configuration,
    locality::Label,
    rating::{Rating, compare_ratings},
    refusal::Refusal,
    scene::Scene,
    usage::Usage,
    worker::{Reach, Tenure, Worker},
};

const UNSHARED: i32 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Grade {
    fitness: Fitness,
    used: i32,
    tenure: Tenure,
    sharing: i32,
}

#[derive(Clone, Debug, Default)]
pub struct Sharing<'a>(BTreeMap<Label<'a>, i32>);

impl<'a> Sharing<'a> {
    pub fn prefer(&mut self, process: Label<'a>, rank: i32) {
        self.0.insert(process, rank);
    }

    fn of(&self, process: Label) -> i32 {
        self.0.get(&process).copied().unwrap_or(UNSHARED)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Vacancy<'a> {
    pub role: Role,
    pub data_center: Label<'a>,
    pub demand: Reach,
}

#[derive(Clone, Copy, Debug)]
pub struct Lead<'s, 'a> {
    pub worker: &'s Worker<'a>,
    pub fitness: Fitness,
    pub used: i32,
}

impl<'a> Lead<'_, 'a> {
    fn welcomes(&self, worker: &Worker<'a>, role: Role, usage: &Usage) -> bool {
        let candidate = (worker.fitness(role), usage.of(worker.process));
        worker.id != self.worker.id && candidate <= (self.fitness, self.used)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Frontend<'s, 'a> {
    pub commit_proxies: Vec<&'s Worker<'a>>,
    pub grv_proxies: Vec<&'s Worker<'a>>,
    pub resolvers: Vec<&'s Worker<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrontendRating {
    pub commit_proxies: Rating,
    pub grv_proxies: Rating,
    pub resolvers: Rating,
}

impl<'s, 'a> Frontend<'s, 'a> {
    pub fn rating(&self, usage: &Usage, host: &impl Host) -> FrontendRating {
        FrontendRating {
            commit_proxies: Rating::of(Role::CommitProxy, &self.commit_proxies, usage, host),
            grv_proxies: Rating::of(Role::GrvProxy, &self.grv_proxies, usage, host),
            resolvers: Rating::of(Role::Resolver, &self.resolvers, usage, host),
        }
    }

    pub fn employ(&self, usage: &mut Usage<'a>) {
        usage.employ(&self.commit_proxies);
        usage.employ(&self.grv_proxies);
        usage.employ(&self.resolvers);
    }
}

impl FrontendRating {
    pub fn ratings(&self) -> [Rating; 3] {
        [self.commit_proxies, self.grv_proxies, self.resolvers]
    }

    pub fn compare(&self, other: &Self) -> Ordering {
        compare_ratings(&self.ratings(), &other.ratings())
    }

    pub fn matches(&self, other: &Self) -> bool {
        self.compare(other).is_eq()
            && self
                .ratings()
                .iter()
                .zip(&other.ratings())
                .all(|(rating, other)| rating.matches(other))
    }
}

pub struct RoleRecruiter<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'c, 'a, H: Host> RoleRecruiter<'c, 'a, H> {
    pub fn recruit_lead(
        &self,
        vacancy: Vacancy<'a>,
        unacceptable: Fitness,
        usage: &mut Usage<'a>,
        sharing: &Sharing<'a>,
    ) -> Result<Lead<'c, 'a>, Refusal> {
        let candidates = self
            .scene
            .cluster
            .workforce
            .iter()
            .filter(|worker| worker.is_reachable(vacancy.demand))
            .filter(|worker| worker.data_center() == vacancy.data_center)
            .filter(|worker| worker.discounted_fitness(vacancy.role) < unacceptable);
        let graded = candidates.fold(BTreeMap::new(), |mut graded, worker| {
            let grade = Grade {
                fitness: worker.discounted_fitness(vacancy.role),
                used: usage.of(worker.process),
                tenure: worker.tenure,
                sharing: sharing.of(worker.process),
            };
            graded.entry(grade).or_insert_with(Vec::new).push(worker);
            graded
        });
        let (grade, workers) = graded.first_key_value().ok_or(Refusal::NoMoreServers)?;
        let worker = workers[index_below(&self.scene.host, workers.len())];
        usage.add(worker.process, 1);
        Ok(Lead {
            worker,
            fitness: grade.fitness.max(Fitness::Good),
            used: grade.used,
        })
    }

    pub fn recruit_all(
        &self,
        vacancy: Vacancy<'a>,
        amount: usize,
        usage: &mut Usage<'a>,
        sharing: &Sharing<'a>,
        lead: Option<Lead<'c, 'a>>,
    ) -> Vec<&'c Worker<'a>> {
        let mut recruited: Vec<&Worker> = lead.iter().map(|lead| lead.worker).collect();
        let candidates = self
            .scene
            .cluster
            .workforce
            .iter()
            .filter(|worker| worker.is_reachable(vacancy.demand) && worker.is_welcome())
            .filter(|worker| worker.data_center() == vacancy.data_center)
            .filter(|worker| lead.is_none_or(|lead| lead.welcomes(worker, vacancy.role, usage)));
        let graded = candidates.fold(BTreeMap::new(), |mut graded, worker| {
            let grade = Grade {
                fitness: worker.fitness(vacancy.role),
                used: usage.of(worker.process),
                tenure: worker.tenure,
                sharing: sharing.of(worker.process),
            };
            graded.entry(grade).or_insert_with(Vec::new).push(worker);
            graded
        });
        let mut groups = graded.into_values();
        while recruited.len() < amount
            && let Some(mut workers) = groups.next()
        {
            shuffle(&self.scene.host, &mut workers);
            workers.truncate(amount - recruited.len());
            usage.employ(&workers);
            recruited.extend(workers);
        }
        recruited
    }

    pub fn recruit_frontend(
        &self,
        data_center: Label<'a>,
        demand: Reach,
        usage: &mut Usage<'a>,
    ) -> Result<Frontend<'c, 'a>, Refusal> {
        let Configuration {
            commit_proxies,
            grv_proxies,
            resolvers,
            ..
        } = self.scene.configuration;
        let vacancy = |role| Vacancy {
            role,
            data_center,
            demand,
        };
        let roles = [
            (Role::CommitProxy, commit_proxies),
            (Role::GrvProxy, grv_proxies),
            (Role::Resolver, resolvers),
        ];
        let mut sharing = Sharing::default();
        let mut leads = Vec::new();
        for (rank, (role, _)) in (0..).zip(roles) {
            let lead = self.recruit_lead(vacancy(role), Fitness::Excluded, usage, &sharing)?;
            sharing.prefer(lead.worker.process, rank);
            leads.push(lead);
        }
        let used = leads.iter().map(|lead| lead.used).max().unwrap_or(0);
        let mut teams = roles.into_iter().zip(leads).map(|((role, amount), lead)| {
            let lead = Some(Lead { used, ..lead });
            self.recruit_all(vacancy(role), amount, usage, &sharing, lead)
        });
        let mut team = || teams.next().unwrap_or_default();
        Ok(Frontend {
            commit_proxies: team(),
            grv_proxies: team(),
            resolvers: team(),
        })
    }
}
