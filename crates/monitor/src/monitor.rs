use std::{
    collections::BTreeMap,
    fs,
    time::{Duration, Instant},
};

use crustacean_options::ini::Ini;
use libc::pid_t;

use crate::{
    errand::{Errand, Outlet, Standing},
    journal::{self, Journal, Severity},
    recipe::{Chatter, Fitness, OnChange, Recipe},
    system::{self, Ended, Ending, LockFile, Owner, Reported, Resident, Signal, Voices},
    watch::{self, Event, Source},
};

const MEMORY_CHECK_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Waiting,
    Loading,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Aftermath {
    Undisturbed,
    Stopped,
    Restarted,
}

enum Alarm {
    Reload(Instant),
    Memory(Instant),
}

impl Alarm {
    fn patience(&self) -> Duration {
        let (Self::Reload(at) | Self::Memory(at)) = self;
        at.saturating_duration_since(Instant::now())
    }
}

pub struct Monitor {
    journal: Journal,
    source: Source,
    lock: LockFile,
    owner: Owner,
    errands: BTreeMap<String, Errand>,
    running: BTreeMap<String, pid_t>,
    memory_checked: Instant,
}

impl Monitor {
    pub fn new(journal: Journal, source: Source, lock: LockFile) -> Self {
        Self {
            journal,
            source,
            lock,
            owner: Owner::default(),
            errands: BTreeMap::new(),
            running: BTreeMap::new(),
            memory_checked: Instant::now(),
        }
    }

    pub fn run(mut self) -> Result<(), Reported> {
        let mut phase = Phase::Loading;
        while phase != Phase::Finished {
            phase = self.step(phase)?;
        }
        Ok(())
    }

    fn step(&mut self, phase: Phase) -> Result<Phase, Reported> {
        match phase {
            Phase::Finished => Ok(Phase::Finished),
            Phase::Loading => {
                self.source.before_load(&self.journal)?;
                self.load();
                self.source.after_load(&self.journal);
                Ok(Phase::Waiting)
            }
            Phase::Waiting => {
                let alarm = self.alarm();
                let patience = alarm.as_ref().map(Alarm::patience);
                let speakers = self.errands.values().flat_map(Errand::listened).collect();
                let events = watch::wait(&mut self.source, &self.journal, speakers, patience);
                Ok(events.into_iter().fold(phase, |phase, event| match phase {
                    Phase::Finished => phase,
                    _ => phase.max(self.react(event, alarm.as_ref())),
                }))
            }
        }
    }

    fn alarm(&self) -> Option<Alarm> {
        let retry = self.errands.values().filter_map(|errand| errand.retry_at);
        let retry = retry.min();
        let mut limited = self.errands.iter().filter(|(id, errand)| {
            errand.recipe.memory.is_some() && self.running.contains_key(*id)
        });
        let check = self.memory_checked + MEMORY_CHECK_INTERVAL;
        let check = limited.next().map(|_| check);
        match (retry, check) {
            (Some(retry), Some(check)) if retry <= check => Some(Alarm::Reload(retry)),
            (_, Some(check)) => Some(Alarm::Memory(check)),
            (retry, None) => retry.map(Alarm::Reload),
        }
    }

    fn react(&mut self, event: Event, alarm: Option<&Alarm>) -> Phase {
        match (event, alarm) {
            (Event::Quiet, Some(Alarm::Memory(_))) => {
                self.check_memory();
                Phase::Waiting
            }
            (Event::Quiet | Event::Changed, _) => Phase::Loading,
            (Event::Asked(Signal::HangUp), _) => {
                self.errands.values_mut().for_each(Errand::reset);
                let consequence = "resetting timeouts and reloading configuration";
                self.acknowledge(Severity::Info, Signal::HangUp, consequence);
                Phase::Loading
            }
            (Event::Asked(signal), _) => {
                self.acknowledge(Severity::Warn, signal, "shutting down");
                self.shut_down();
                Phase::Finished
            }
            (Event::Spoke(outlet), _) => {
                let errands = self.errands.values_mut();
                errands.for_each(|errand| errand.pass_on(&self.journal, outlet));
                Phase::Waiting
            }
            (Event::ChildEnded, _) => {
                self.collect_ended();
                Phase::Waiting
            }
        }
    }

    fn acknowledge(&self, severity: Severity, signal: Signal, consequence: &str) {
        let (number, name) = (signal as i32, signal.description());
        let text = format!("Received signal {number} ({name}), {consequence}");
        self.journal.tell(severity, &text);
    }

    fn load(&mut self) {
        let path = self.source.configuration().to_owned();
        let text = format!("Loading configuration {path}");
        self.journal.tell(Severity::Info, &text);
        match fs::read(&path).map(|contents| Ini::read(&contents)) {
            Err(error) => {
                let code = error.raw_os_error().unwrap_or_default();
                let text = format!(
                    "Unable to load configuration file {path} (SI_Error: -3, errno: {code})"
                );
                self.journal.tell(Severity::Error, &text);
                self.rearrange_all(&Ini::default());
            }
            Ok(ini) => {
                let owner = Owner::configured(&self.journal, &ini);
                owner.into_iter().for_each(|owner| {
                    self.hand_over(owner);
                    self.rearrange_all(&ini);
                    self.start_missing(&ini);
                });
            }
        }
    }

    fn hand_over(&mut self, owner: Owner) {
        let running = self.running.keys().filter(|id| {
            let errand = self.errands.get(*id);
            let on_change = errand.map(|errand| errand.recipe.manner.on_change);
            owner != self.owner && on_change == Some(OnChange::Stop)
        });
        let affected = running.cloned().collect::<Vec<_>>();
        affected.iter().for_each(|id| {
            self.stop(id);
            self.errands.remove(id);
        });
        self.owner = owner;
    }

    fn rearrange_all(&mut self, ini: &Ini) {
        let running = self.running.keys().cloned().collect::<Vec<_>>();
        let rearranged = running
            .into_iter()
            .map(|id| (self.rearrange(ini, &id), id))
            .collect::<Vec<_>>();
        let disturbed = rearranged
            .iter()
            .filter(|(aftermath, _)| *aftermath != Aftermath::Undisturbed);
        disturbed.for_each(|(_, id)| self.stop(id));
        let restarted = rearranged
            .iter()
            .filter(|(aftermath, _)| *aftermath == Aftermath::Restarted);
        restarted.for_each(|(_, id)| self.start(id, Duration::ZERO));
    }

    fn rearrange(&mut self, ini: &Ini, id: &str) -> Aftermath {
        let journal = &self.journal;
        let errand = self.errands.get_mut(id).filter(|errand| {
            let label = &errand.recipe.label.text;
            let is_configured = ini.has(label);
            (!is_configured).then(|| {
                journal.tell(Severity::Info, &format!("Deconfigured {label}"));
            });
            is_configured
        });
        match errand {
            None => self.dismiss(id),
            Some(errand) => {
                let label = errand.recipe.label.clone();
                let recipe = Recipe::read(journal, ini, &label.section, id);
                let (before, after) = (errand.recipe.manner.on_change, recipe.manner.on_change);
                let is_same = errand.recipe.words == recipe.words;
                let title = |title: &str| {
                    let text = format!("{title} configuration for {}", label.text);
                    journal.tell(Severity::Info, &text);
                };
                match (is_same, before, after) {
                    (true, OnChange::Stop, _) | (true, _, OnChange::Keep) => {
                        title("Updated");
                        errand.update(recipe);
                        Aftermath::Undisturbed
                    }
                    (_, _, OnChange::Stop) => {
                        title("Found new");
                        *errand = Errand::new(journal, recipe);
                        Aftermath::Restarted
                    }
                    (false, _, OnChange::Keep) => {
                        title("Found new");
                        *errand = Errand::new(journal, recipe);
                        Aftermath::Undisturbed
                    }
                }
            }
        }
    }

    fn dismiss(&mut self, id: &str) -> Aftermath {
        let errand = self.errands.get_mut(id);
        let on_change = errand.map(|errand| {
            errand.standing = Standing::Deconfigured;
            errand.recipe.manner.on_change
        });
        match on_change {
            Some(OnChange::Keep) => Aftermath::Undisturbed,
            _ => {
                self.errands.remove(id);
                Aftermath::Stopped
            }
        }
    }

    fn start_missing(&mut self, ini: &Ini) {
        let sections = ini.sections().filter_map(|id| {
            let (section, _) = id.rsplit_once('.')?;
            Some((section, id))
        });
        sections.for_each(|(section, id)| {
            let is_missing = !self.running.contains_key(id);
            let journal = &self.journal;
            let missing = is_missing.then(|| {
                self.errands.entry(id.into()).or_insert_with(|| {
                    Errand::new(journal, Recipe::read(journal, ini, section, id))
                })
            });
            let due = missing.filter(|errand| errand.is_due()).map(|_| ());
            due.into_iter().for_each(|()| {
                let text = format!("Starting {id}");
                self.journal.tell(Severity::Info, &text);
                self.start(id, Duration::ZERO);
            });
        });
    }

    fn start(&mut self, id: &str, delay: Duration) {
        let errand = self.errands.get_mut(id);
        let fit = errand.filter(|errand| errand.recipe.fitness == Fitness::Fit);
        fit.into_iter().for_each(|errand| {
            let voices = Voices {
                output: errand.output.as_ref().map(Outlet::entrance),
                errors: errand.errors.as_ref().map(Outlet::entrance),
            };
            match system::launch(&errand.recipe, voices, self.owner, delay) {
                Ok(process) => {
                    errand.started(delay);
                    self.running.insert(id.into(), process);
                }
                Err(error) => {
                    let delay = errand.failed_to_start().as_secs();
                    let program = errand.recipe.words.first().cloned().unwrap_or_default();
                    let label = &errand.recipe.label.text;
                    let text = format!(
                        "Unable to fork new {program} process, \
                         restarting {label} in {delay} seconds"
                    );
                    self.journal.blame_on(&error, "fork", &text);
                }
            }
        });
    }

    fn terminate(&self, process: pid_t) {
        let text = format!("Killing process {process}");
        self.journal.tell(Severity::Info, &text);
        system::send(process, Signal::Terminate);
    }

    fn stop(&mut self, id: &str) {
        let process = self.running.remove(id);
        process.into_iter().for_each(|process| {
            self.terminate(process);
            system::wait_for(process);
        });
    }

    fn shut_down(&self) {
        Signal::Child.handle(libc::SIG_IGN);
        Signal::unblock_all();
        match self.journal.outlet {
            journal::Outlet::System => system::send(0, Signal::HangUp),
            journal::Outlet::Console => {
                let processes = self.running.values();
                processes.for_each(|process| self.terminate(*process));
            }
        }
        system::wait_for_children();
        self.lock.remove();
    }

    fn check_memory(&mut self) {
        self.memory_checked = Instant::now();
        let limited = self.running.iter().filter_map(|(id, process)| {
            let errand = self.errands.get(id)?;
            Some((errand, *process, errand.recipe.memory?))
        });
        let excessive = limited.filter(|(errand, process, limit)| {
            let label = &errand.recipe.label.text;
            let used = self.resident(label, *process);
            let is_excessive = used > *limit;
            is_excessive.then(|| {
                let text = format!(
                    "Process {process} being killed for exceeding resident memory limit, \
                     current {used} , limit {limit}\n"
                );
                self.journal.note(Severity::Warn, label, text.as_bytes());
            });
            is_excessive
        });
        let excessive = excessive.map(|(_, process, _)| process);
        let excessive = excessive.collect::<Vec<_>>();
        excessive
            .iter()
            .for_each(|process| self.terminate(*process));
    }

    fn resident(&self, label: &str, process: pid_t) -> u64 {
        let complain = |text: &str| {
            let text = format!("Unable to {text} for {label}");
            self.journal.tell(Severity::Warn, &text);
            0
        };
        match Resident::of(process) {
            Resident::Bytes(bytes) => bytes,
            Resident::Unopened => complain("open stat file"),
            Resident::Unparsed => complain("parse rss size"),
        }
    }

    fn collect_ended(&mut self) {
        let journal_ended = std::iter::from_fn(|| system::next_ended(&self.journal));
        let ended = journal_ended.collect::<Vec<_>>();
        ended.iter().for_each(|ended| self.replace(ended));
    }

    fn replace(&mut self, ended: &Ended) {
        let known = self.running.iter();
        let known = known.filter(|(_, process)| **process == ended.process);
        let known = known.map(|(id, _)| id.clone()).collect::<Vec<_>>();
        known.iter().for_each(|id| {
            self.running.remove(id);
            let standing = self.errands.get(id).map(|errand| errand.standing);
            match standing {
                Some(Standing::Configured) => {
                    let delay = self.delay_after(id, ended);
                    self.start(id, delay);
                }
                _ => drop(self.errands.remove(id)),
            }
        });
    }

    fn delay_after(&mut self, id: &str, ended: &Ended) -> Duration {
        let errand = self.errands.get_mut(id);
        errand.map_or(Duration::ZERO, |errand| {
            let delay = errand.next_delay();
            let label = &errand.recipe.label.text;
            let report = |severity: Severity, what: &str, delay: Duration| {
                let (process, seconds) = (ended.process, delay.as_secs());
                let text = format!("Process {process} {what}, restarting in {seconds} seconds\n");
                self.journal.note(severity, label, text.as_bytes());
                delay
            };
            match (errand.recipe.manner.chatter, ended.ending) {
                (Chatter::Quiet, _) => delay,
                (Chatter::Spoken, Ending::Exited(0)) => {
                    report(Severity::Warn, "exited 0", Duration::ZERO)
                }
                (Chatter::Spoken, Ending::Exited(code)) => {
                    report(Severity::Error, &format!("exited {code}"), delay)
                }
                (Chatter::Spoken, Ending::Signalled(signal)) => {
                    let what = format!("terminated by signal {signal}");
                    report(Severity::Warn, &what, delay)
                }
                (Chatter::Spoken, Ending::Unknown) => {
                    report(Severity::WarnAlways, "exited for unknown reason", delay)
                }
            }
        })
    }
}
