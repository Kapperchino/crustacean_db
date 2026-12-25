use std::{ffi::CStr, future::pending, ops::Range};

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    priority::Priority,
};

const JUMP: Site = Site {
    component: "ClusterRecovery",
    number: 1156,
};

const JUMPS: Range<i64> = 0..10_000_000;

const STOPPED: &str = "Recovery stopped because too many recoveries have happened since the last time the cluster was fully_recovered. Set --knob-max-generations-override on your server processes to a value larger than OldGenerations to resume recovery once the underlying problem has been fixed.";

const DELAYED: &str = "Recovery is delayed because too many recoveries have happened since the last time the cluster was fully_recovered. Set --knob-max-generations-override on your server processes to a value larger than OldGenerations to resume recovery once the underlying problem has been fixed.";

#[derive(Clone, Copy, Debug)]
pub struct Tolerance {
    pub overridden: f64,
    pub stopping: f64,
    pub slowing: f64,
    pub seconds_each: f64,
    pub calming: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Pace {
    Unhindered,
    Delayed { seconds: f64 },
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    Unreliable,
    Calmed,
}

#[derive(Clone, Copy, Debug)]
pub struct Backlog {
    pub old_generations: usize,
    pub tolerance: Tolerance,
}

impl Backlog {
    fn exceeds(&self, threshold: f64) -> bool {
        let limit = threshold.max(self.tolerance.overridden);
        self.old_generations as f64 > limit
    }

    fn reaches(&self, threshold: f64) -> bool {
        self.exceeds(self.tolerance.overridden) && self.old_generations as f64 >= threshold
    }

    pub fn pace(&self) -> Pace {
        let surplus = self.old_generations as f64 - self.tolerance.slowing;
        match (
            self.reaches(self.tolerance.stopping),
            self.exceeds(self.tolerance.slowing),
        ) {
            (true, _) => Pace::Stopped,
            (false, true) => Pace::Delayed {
                seconds: self.tolerance.seconds_each * surplus,
            },
            (false, false) => Pace::Unhindered,
        }
    }

    pub fn network(&self, setting: Setting) -> Network {
        match (setting, self.exceeds(self.tolerance.calming)) {
            (Setting::Simulated, true) => Network::Calmed,
            _ => Network::Unreliable,
        }
    }

    pub async fn hold(self, host: impl Host) -> Result<Network, Fault> {
        let report = |kind: &'static CStr, reason: &str| {
            host.report(
                Event::error(kind)
                    .detail(c"OldGenerations", self.old_generations)
                    .detail(c"Reason", reason.to_owned()),
            );
        };
        match self.pace() {
            Pace::Unhindered => {}
            Pace::Delayed { seconds } => {
                report(c"RecoveryDelayedTooManyOldGenerations", DELAYED);
                host.pause(seconds, Priority::DEFAULT_DELAY).await?;
            }
            Pace::Stopped => {
                report(c"RecoveryStoppedTooManyOldGenerations", STOPPED);
                pending::<()>().await;
            }
        }
        Ok(self.network(host.setting()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version(pub i64);

#[derive(Clone, Copy, Debug)]
pub struct Succession {
    pub previous_end: Version,
    pub gap: i64,
    pub floor: Version,
}

impl Succession {
    pub fn first_version(&self, host: &impl Host) -> Version {
        match self.previous_end {
            Version(0) => Version(1),
            Version(end) => {
                let next = self.floor.0.max(end + self.gap);
                Version(next + Self::jump(host))
            }
        }
    }

    fn jump(host: &impl Host) -> i64 {
        match host.misbehaves(JUMP, Odds::Usual) {
            true => host.between(JUMPS),
            false => 0,
        }
    }
}
