use crustacean_runtime::event::Value;

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    Failed,
    Undesired,
    Misconfigured,
    Wiggling,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Serving,
    Discarded,
    Redundant,
}

impl Duty {
    fn is_sound(self, tally: &Tally) -> Answer {
        match (self, tally.undesired, tally.failed) {
            (Self::Serving, 0, 0) => Answer::Yes,
            _ => Answer::No,
        }
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counting {
    Ignored,
    Awaited,
    Counted,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Answer {
    #[default]
    No,
    Yes,
}

impl Answer {
    fn any(count: usize) -> Self {
        match count {
            0 => Self::No,
            _ => Self::Yes,
        }
    }

    pub fn and(self, other: Self) -> Self {
        match self {
            Self::Yes => other,
            Self::No => Self::No,
        }
    }

    pub fn or(self, other: Self) -> Self {
        match self {
            Self::Yes => Self::Yes,
            Self::No => other,
        }
    }

    fn step_to(self, next: Self) -> i32 {
        next as i32 - self as i32
    }
}

impl From<bool> for Answer {
    fn from(holds: bool) -> Self {
        match holds {
            true => Self::Yes,
            false => Self::No,
        }
    }
}

impl From<Answer> for Value {
    fn from(answer: Answer) -> Self {
        Self::from(answer as i64)
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub size: usize,
    pub failed: usize,
    pub undesired: usize,
    pub misconfigured: usize,
    pub wiggling: usize,
}

impl Tally {
    pub fn of(size: usize, troubles: &[Trouble]) -> Self {
        let count = |kind| troubles.iter().filter(|trouble| **trouble == kind).count();
        Self {
            size,
            failed: count(Trouble::Failed),
            undesired: count(Trouble::Undesired),
            misconfigured: count(Trouble::Misconfigured),
            wiggling: count(Trouble::Wiggling),
        }
    }

    pub fn left(&self) -> usize {
        self.size - self.failed
    }

    fn signs(&self) -> Signs {
        Signs {
            left: self.left(),
            undesired: Answer::any(self.undesired),
            misconfigured: Answer::any(self.misconfigured),
            wiggling: Answer::any(self.wiggling),
        }
    }

    fn only_wiggles(&self) -> Answer {
        match [self.misconfigured, self.undesired] == [self.wiggling; 2] {
            true => Answer::any(self.wiggling),
            false => Answer::No,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Signs {
    pub left: usize,
    pub undesired: Answer,
    pub misconfigured: Answer,
    pub wiggling: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Scene {
    pub settled: Answer,
    pub none_healthy: Answer,
    pub condemned: Answer,
    pub fit: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Priorities {
    pub healthy: i32,
    pub wiggling: i32,
    pub undesired: i32,
    pub redundant: i32,
    pub populate_region: i32,
    pub unhealthy: i32,
    pub two_left: i32,
    pub one_left: i32,
    pub failed: i32,
    pub none_left: i32,
}

impl Priorities {
    pub fn of(&self, duty: Duty, tally: &Tally) -> i32 {
        match (tally.size, tally.left()) {
            (0, _) => self.populate_region,
            (size, left) if left < size => self.degraded(left),
            _ => self.complete(duty, tally),
        }
    }

    fn degraded(&self, left: usize) -> i32 {
        match left {
            0 => self.none_left,
            1 => self.one_left,
            2 => self.two_left,
            _ => self.unhealthy,
        }
    }

    fn complete(&self, duty: Duty, tally: &Tally) -> i32 {
        let signs = tally.signs();
        match (duty, tally.only_wiggles(), signs.misconfigured) {
            (Duty::Serving, Answer::Yes, _) => self.wiggling,
            (Duty::Redundant, ..) => self.redundant,
            (Duty::Discarded, ..) | (_, _, Answer::Yes) => self.unhealthy,
            _ => match signs.undesired {
                Answer::Yes => self.undesired,
                Answer::No => self.healthy,
            },
        }
    }

    pub fn of_missing(&self, duty: Duty) -> i32 {
        match duty {
            Duty::Redundant => self.redundant,
            Duty::Serving | Duty::Discarded => self.unhealthy,
        }
    }

    pub fn of_shard(&self, own: i32, condemned: Answer, holders: &[Holder], duty: Duty) -> i32 {
        let start = match condemned {
            Answer::Yes => self.failed,
            Answer::No => own,
        };
        let holders = match start < self.failed {
            true => holders,
            false => &[],
        };
        let nobody = holders.iter().position(|held| *held == Holder::Nobody);
        let counted = nobody.map_or(holders.len(), |position| position + 1);
        holders[..counted].iter().fold(start, |highest, holder| {
            highest.max(match holder {
                Holder::Nobody => self.populate_region,
                Holder::Team(priority) => *priority,
                Holder::Untracked => self.of_missing(duty),
                Holder::Departed => highest,
            })
        })
    }
}

#[repr(C, i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder {
    Nobody,
    Team(i32),
    Untracked,
    Departed,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Sighting {
    pub signs: Signs,
    pub healthy: Answer,
    pub optimal: Answer,
    pub recheck: Answer,
    pub changed: Answer,
    pub priority: i32,
    pub joined_healthy: Answer,
    pub joined_optimal: Answer,
    pub healthy_step: i32,
    pub optimal_step: i32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Tracker {
    pub duty: Duty,
    pub counting: Counting,
    pub signs: Signs,
    pub settled: Answer,
    pub none_healthy: Answer,
    pub healthy: Answer,
    pub optimal: Answer,
}

impl Tracker {
    pub fn new(
        duty: Duty,
        counting: Counting,
        size: usize,
        misconfigured: Answer,
        none_healthy: Answer,
    ) -> Self {
        Self {
            duty,
            counting,
            signs: Signs {
                left: size,
                undesired: Answer::No,
                misconfigured,
                wiggling: Answer::No,
            },
            settled: Answer::No,
            none_healthy,
            healthy: Answer::No,
            optimal: Answer::No,
        }
    }

    pub fn observe(&mut self, tally: Tally, scene: Scene, priorities: &Priorities) -> Sighting {
        let signs = tally.signs();
        let healthy = self.duty.is_sound(&tally);
        let optimal = scene.fit.and(healthy);
        let recheck = match healthy {
            Answer::Yes => Answer::No,
            Answer::No => self.stirred_by(scene),
        };
        let changed = match self.signs == signs {
            true => recheck,
            false => Answer::Yes,
        };
        let sighting = Sighting {
            signs,
            healthy,
            optimal,
            recheck,
            changed,
            priority: priorities.of(self.duty, &tally),
            joined_healthy: Answer::No,
            joined_optimal: Answer::No,
            healthy_step: 0,
            optimal_step: 0,
        };
        self.settled = scene.settled;
        self.none_healthy = scene.none_healthy;
        self.signs = signs;
        match (self.counting, changed) {
            (Counting::Awaited, _) => self.join(sighting),
            (Counting::Counted, Answer::Yes) => self.step(sighting),
            (Counting::Ignored, _) | (Counting::Counted, Answer::No) => sighting,
        }
    }

    fn stirred_by(&self, scene: Scene) -> Answer {
        let regained = match scene.none_healthy {
            Answer::Yes => Answer::No,
            Answer::No => self.none_healthy,
        };
        let settled = match self.settled == scene.settled {
            true => Answer::No,
            false => Answer::Yes,
        };
        settled.or(regained).or(scene.condemned)
    }

    fn join(&mut self, sighting: Sighting) -> Sighting {
        self.counting = Counting::Counted;
        self.healthy = sighting.healthy;
        self.optimal = sighting.optimal;
        Sighting {
            joined_healthy: sighting.healthy,
            joined_optimal: sighting.optimal,
            ..sighting
        }
    }

    fn step(&mut self, sighting: Sighting) -> Sighting {
        let healthy = std::mem::replace(&mut self.healthy, sighting.healthy);
        let optimal = std::mem::replace(&mut self.optimal, sighting.optimal);
        Sighting {
            healthy_step: healthy.step_to(sighting.healthy),
            optimal_step: optimal.step_to(sighting.optimal),
            ..sighting
        }
    }
}
