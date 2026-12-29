use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Transaction},
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_options::line::{Dialect, Ending, Line};
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

use crate::{
    alarm::Alarm,
    commands::{
        audits, blobs, caches, checks, classes, configuration, configuration_file, coordinators,
        data::{self, Change, Shown},
        distribution, exclusion, feeds,
        heat::{self, Stores},
        idempotency, inclusion, knobs, locations, locks, maintenance, metaclusters, options,
        profile, quarantine, quotas, ranges, replicas, rescue, scans,
        status::{self, Frame},
        tenancy, tenant_groups, tenants, throttles, transactions, versions,
        workers::{self, Deed, Roster},
    },
    desk::{Availability, Desk, Verdict},
    manual::{Manual, Standing},
    number,
    session::{Extent, Session, interruptible},
    switches::Catalogue,
    text::{escaped, visible, wrapped},
};

const BROKEN: &[u8] = b"parse_error";
const PROMPT: &str = "fdb> ";
const DANGEROUS: [&str; 4] = ["writemode", "expensive_data_check", "unlock", "blobrange"];
const PASSPHRASE_LENGTH: usize = 10;
const PASSPHRASE_PROMPT: &str = "Repeat the above passphrase if you would like to proceed:";
const CONNECTION_PATIENCE: f64 = 3.0;
const TENANT_NEEDED: &str = "ERROR: tenant name required. Use the `usetenant' command to select a \
                             tenant or enable the `RAW_ACCESS' option to read raw keys.";
const TENANT_GONE: &str = "WARNING: the active tenant was deleted. Use the `usetenant' or \
                           `defaulttenant' command to choose a new tenant.\n";
const OPTIONS_TITLE: &str =
    "\nThe following options are available to be set using the `option' command:\n\n";
const WRITES_OFF: &str = "ERROR: writemode must be enabled to set or clear keys in the database.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Greeting {
    WithStatus,
    WithoutStatus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    Prompt(Greeting),
    Given(Bytes),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Writes {
    Allowed,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Company {
    Alone,
    AmongOthers,
}

pub struct Shell<D: Desk> {
    desk: D,
    manual: Manual,
    catalogue: Catalogue,
    session: Session<D>,
    alarm: Alarm<D>,
    writes: Writes,
    roster: Roster,
    stores: Stores,
    frame: Frame,
}

fn spelled(words: &[Bytes]) -> String {
    words
        .iter()
        .map(|word| format!(" {}", escaped(word)))
        .collect()
}

fn unknown(command: &[u8]) -> String {
    format!(
        "ERROR: Unknown command `{}'. Try `help'?\n",
        visible(command)
    )
}

fn missing(command: &[u8]) -> String {
    format!(
        "ERROR: The command `{}' is not available in this fdbcli\n",
        visible(command)
    )
}

fn statements(line: &Line) -> Vec<Vec<Bytes>> {
    let mut statements = line.statements.clone();
    if let (Ending::Malformed | Ending::Unclosed, Some(last)) = (line.ending, statements.last_mut())
    {
        last.insert(0, Bytes::from_static(BROKEN));
    }
    statements
}

impl<D: Desk> Shell<D> {
    pub fn new(desk: D) -> Self {
        Self {
            manual: Manual::default(),
            catalogue: Catalogue::default(),
            session: Session::new(desk.clone()),
            alarm: Alarm::new(desk.clone()),
            writes: Writes::Refused,
            roster: Roster::new(),
            stores: Stores::new(),
            frame: Frame::Spaced,
            desk,
        }
    }

    pub async fn run(mut self, source: Source) -> Result<Verdict, Fault> {
        self.connect().await?;
        match source {
            Source::Given(line) => {
                self.frame = Frame::Bare;
                self.perform(&line).await
            }
            Source::Prompt(greeting) => {
                self.greet(greeting).await?;
                self.converse().await
            }
        }
    }

    async fn connect(&mut self) -> Result<(), Fault> {
        let changed = |fault: &Fault| fault.code == ErrorCode::CLUSTER_VERSION_CHANGED;
        let mut outcome = self.reach().await;
        while let Err(fault) = outcome.as_ref()
            && changed(fault)
        {
            let transaction = self.session.management()?;
            transaction.recover(*fault).await?;
            outcome = self.reach().await;
        }
        match outcome {
            Err(fault) if fault != Fault::CANCELLED => {
                self.desk.warn(&format!(
                    "ERROR: unexpected error {} while initializing the multiversion database\n",
                    fault.code.0
                ));
                Ok(())
            }
            outcome => outcome,
        }
    }

    async fn reach(&mut self) -> Result<(), Fault> {
        let transaction = self.session.management()?;
        transaction.claim(Privilege::LockAware)?;
        let patience = self
            .desk
            .host()
            .pause(CONNECTION_PATIENCE, Priority::DEFAULT_DELAY);
        match select(patience, transaction.read_version()).await {
            Either::Left((waited, _)) => waited,
            Either::Right((version, _)) => version.map(drop),
        }
    }

    async fn greet(&self, greeting: Greeting) -> Result<(), Fault> {
        match greeting {
            Greeting::WithStatus => interruptible(&self.desk, status::greet(&self.desk)).await?,
            Greeting::WithoutStatus => self.desk.tell("\n"),
        }
        let welcome = "Welcome to the fdbcli. For help, type `help'.\n";
        self.desk.tell(welcome);
        Ok(())
    }

    async fn converse(&mut self) -> Result<Verdict, Fault> {
        let mut verdict = Verdict::Done;
        while verdict != Verdict::Leave {
            self.alarm.silence();
            verdict = match self.desk.read_line(PROMPT).await? {
                None => {
                    self.desk.tell("\n");
                    Verdict::Leave
                }
                Some(line) if line.is_empty() => Verdict::Done,
                Some(line) => {
                    self.remember(&line);
                    self.perform(&line).await?
                }
            };
        }
        Ok(verdict)
    }

    fn remember(&self, line: &[u8]) {
        let mentions = |word: &&str| line.windows(word.len()).any(|part| part == word.as_bytes());
        if !DANGEROUS.iter().any(mentions) {
            self.desk.remember(line);
        }
    }

    fn log(&self, id: Uid, line: &[u8]) -> Event {
        let event = Event::info(c"CLICommandLog").about(id.0);
        event.detail(c"Command", line)
    }

    async fn perform(&mut self, line: &[u8]) -> Result<Verdict, Fault> {
        self.alarm.arm();
        let id = self.desk.unique_id();
        self.desk.host().report(self.log(id, line));
        let line = Line::parse(Dialect::Shell, line);
        let complaint = match line.ending {
            Ending::Whole => None,
            Ending::Malformed => Some("ERROR: malformed escape sequence"),
            Ending::Unclosed => Some("ERROR: unterminated quote"),
        };
        if let Some(complaint) = complaint {
            self.desk.tell(&format!("{complaint}\n"));
            self.desk
                .host()
                .report(self.log(id, &line.text).detail(c"Error", complaint));
        }
        match self.perform_all(statements(&line)).await {
            Ok(Verdict::Leave) => Ok(Verdict::Leave),
            Ok(verdict) => {
                let failed = i64::from(verdict == Verdict::Failed);
                self.desk
                    .host()
                    .report(self.log(id, &line.text).detail(c"IsError", failed));
                Ok(verdict)
            }
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) => self.recover(fault),
        }
    }

    fn recover(&mut self, fault: Fault) -> Result<Verdict, Fault> {
        match fault.code {
            ErrorCode::TENANT_NAME_REQUIRED => self.desk.warn(&wrapped(TENANT_NEEDED)),
            _ => self.desk.warn(&format!(
                "ERROR: {} ({})\n",
                self.desk.reason(fault),
                fault.code.0
            )),
        }
        if self.session.extent() == Extent::Open {
            self.desk.tell("Rolling back current transaction\n");
            self.session.roll_back()?;
        }
        Ok(Verdict::Failed)
    }

    async fn perform_all(&mut self, statements: Vec<Vec<Bytes>>) -> Result<Verdict, Fault> {
        let company = match statements.len() {
            0 | 1 => Company::Alone,
            _ => Company::AmongOthers,
        };
        let mut statements = statements.into_iter();
        let mut verdict = Verdict::Done;
        while verdict == Verdict::Done && statements.len() > 0 {
            let words = statements.next().unwrap_or_default();
            verdict = self.perform_statement(&words, company).await?;
        }
        if verdict == Verdict::Failed && statements.len() > 0 {
            self.desk.tell(
                "WARNING: the previous command failed, the remaining commands will not be \
                 executed.\n",
            );
        }
        Ok(verdict)
    }

    async fn perform_statement(
        &mut self,
        words: &[Bytes],
        company: Company,
    ) -> Result<Verdict, Fault> {
        match words {
            [] => Ok(Verdict::Done),
            [first, rest @ ..] if first == BROKEN => {
                self.desk
                    .warn("ERROR: Command failed to completely parse.\n");
                if !rest.is_empty() {
                    self.desk
                        .warn("ERROR: Not running partial or malformed command:");
                    self.desk.tell(&format!("{}\n", spelled(rest)));
                }
                Ok(Verdict::Failed)
            }
            [first, ..] => {
                if company == Company::AmongOthers {
                    self.desk.tell(&format!(">>>{}\n", spelled(words)));
                }
                match (self.manual.standing(first), self.desk.availability(first)) {
                    (Standing::Unknown, _) => {
                        self.desk.warn(&unknown(first));
                        Ok(Verdict::Failed)
                    }
                    (_, Availability::Missing) => {
                        self.desk.warn(&missing(first));
                        Ok(Verdict::Failed)
                    }
                    (_, Availability::Available) => match self.command(words).await? {
                        Verdict::Misused => Ok(self.misuse(first)),
                        verdict => Ok(verdict),
                    },
                }
            }
        }
    }

    fn misuse(&self, command: &[u8]) -> Verdict {
        match self.manual.entry(command) {
            Some(entry) => self.desk.tell(&format!("Usage: {}\n", entry.usage)),
            None => self.desk.warn(&format!(
                "ERROR: Unknown command `{}'\n",
                String::from_utf8_lossy(command)
            )),
        }
        Verdict::Failed
    }

    fn help(&self, topic: Option<&[u8]>) -> Verdict {
        self.desk.tell(&match topic {
            None | Some(b"help") => self.manual.overview(),
            Some(b"escaping") => self.manual.escaping().to_string(),
            Some(b"options") => format!("{OPTIONS_TITLE}{}", self.catalogue.explanation()),
            Some(topic) => self.manual.explain(topic),
        });
        Verdict::Done
    }

    async fn sleep(&self, seconds: &[u8]) -> Result<Verdict, Fault> {
        match number::real(seconds) {
            None => Ok(self.misuse(b"sleep")),
            Some(seconds) => {
                self.desk
                    .host()
                    .pause(seconds, Priority::DEFAULT_DELAY)
                    .await?;
                Ok(Verdict::Done)
            }
        }
    }

    async fn change(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        let texts: Vec<&[u8]> = words.iter().map(|word| &word[..]).collect();
        let change = match (&texts[..], words) {
            ([b"set", key, value], _) => Some(Change::Set { key, value }),
            ([b"clear", key], _) => Some(Change::Clear { key }),
            ([b"clearrange", ..], [_, begin, end]) => Some(Change::ClearRange { begin, end }),
            _ => None,
        };
        match (self.writes, change) {
            (Writes::Refused, _) => {
                self.desk.warn(WRITES_OFF);
                Ok(Verdict::Failed)
            }
            (Writes::Allowed, None) => Ok(self.misuse(texts[0])),
            (Writes::Allowed, Some(change)) => data::change(&mut self.session, change).await,
        }
    }

    fn switch_writes(&mut self, writes: Writes) -> Verdict {
        self.writes = writes;
        Verdict::Done
    }

    fn set_option(&mut self, words: &[Bytes]) -> Verdict {
        let (session, catalogue) = (&mut self.session, &self.catalogue);
        match words {
            [_] => options::list(session, catalogue),
            [_, state, name, rest @ ..] if state == "on" && rest.len() < 2 => {
                options::enable(session, catalogue, name, rest.first())
            }
            [_, state, name] if state == "off" => options::disable(session, catalogue, Some(name)),
            [_, state, _, _] if state == "off" => options::disable(session, catalogue, None),
            [_, state, _] | [_, state, _, _] => options::misspell(session, state),
            _ => self.misuse(b"option"),
        }
    }

    async fn manage_tenants(&mut self, deed: &[u8], rest: &[Bytes]) -> Result<Verdict, Fault> {
        match tenancy::Deed::named(deed) {
            None => {
                self.misuse(b"tenant");
                Ok(Verdict::Done)
            }
            Some(deed) => interruptible(&self.desk, tenancy::run(&self.desk, deed, rest)).await,
        }
    }

    async fn use_tenants(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        match words {
            [_, deed, rest @ ..] => {
                let verdict = self.manage_tenants(deed, rest).await?;
                let own = self.session.tenant.as_ref();
                let is_gone = deed == "delete" && own.is_some() && rest.first() == own;
                if verdict == Verdict::Done && is_gone {
                    self.desk.tell(&wrapped(TENANT_GONE));
                }
                Ok(verdict)
            }
            _ => self.manage_tenants(b"", &[]).await,
        }
    }

    async fn manage_metacluster(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        let deed = words
            .get(1)
            .and_then(|word| metaclusters::Deed::named(word));
        match deed {
            None => {
                self.misuse(b"metacluster");
                Ok(Verdict::Done)
            }
            Some(deed) => {
                let work = metaclusters::run(&self.desk, deed, &words[2..]);
                interruptible(&self.desk, work).await
            }
        }
    }

    async fn use_tenant_groups(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        let deed = words
            .get(1)
            .and_then(|word| tenant_groups::Deed::named(word));
        match deed {
            None => {
                self.misuse(b"tenantgroup");
                Ok(Verdict::Done)
            }
            Some(deed) => {
                let work = tenant_groups::run(&self.desk, deed, &words[2..]);
                interruptible(&self.desk, work).await
            }
        }
    }

    async fn unlock(&mut self, id: Uid) -> Result<Verdict, Fault> {
        let passphrase = self.desk.letters(PASSPHRASE_LENGTH);
        self.alarm.silence();
        self.desk.tell(&format!(
            "Unlocking the database is a potentially dangerous operation.\n{passphrase}\n"
        ));
        self.desk.flush();
        let repeated = self.desk.read_line(PASSPHRASE_PROMPT).await?;
        self.alarm.arm();
        match repeated.is_some_and(|repeated| repeated == passphrase) {
            true => interruptible(&self.desk, locks::unlock(&self.desk, id)).await,
            false => {
                self.desk.warn("ERROR: Incorrect passphrase entered.\n");
                Ok(Verdict::Failed)
            }
        }
    }

    async fn manage_workers(&mut self, deed: Deed, words: &[Bytes]) -> Result<Verdict, Fault> {
        let transaction = self.session.management()?;
        let (desk, roster) = (&self.desk, &mut self.roster);
        interruptible(desk, workers::run(desk, &transaction, roster, deed, words)).await
    }

    async fn manage(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        let desk = &self.desk;
        match &words[0][..] {
            b"advanceversion" => interruptible(desk, versions::advance(desk, words)).await,
            b"audit_storage" => interruptible(desk, audits::run(desk, words)).await,
            b"get_audit_status" => interruptible(desk, audits::status(desk, words)).await,
            b"blobkey" => interruptible(desk, blobs::trace(desk, words)).await,
            b"blobrange" => interruptible(desk, blobs::manage(desk, words)).await,
            b"blobrestore" => interruptible(desk, blobs::restore(desk, words)).await,
            b"changefeed" => interruptible(desk, feeds::run(desk, &mut self.alarm, words)).await,
            b"checkall" => interruptible(desk, replicas::check(desk, words)).await,
            b"getlocation" => interruptible(desk, replicas::locate(desk, words)).await,
            b"cache_range" => interruptible(desk, caches::run(desk, words)).await,
            b"consistencycheck" => {
                let transaction = self.session.management()?;
                let extent = self.session.extent();
                interruptible(desk, checks::run(desk, &transaction, extent, words)).await
            }
            b"configure" => {
                let work = configuration::run(desk, &mut self.alarm, words);
                interruptible(desk, work).await
            }
            b"fileconfigure" => interruptible(desk, configuration_file::run(desk, words)).await,
            b"hotrange" => interruptible(desk, heat::run(desk, &mut self.stores, words)).await,
            b"location_metadata" => interruptible(desk, locations::run(desk, words)).await,
            b"rangeconfig" => interruptible(desk, ranges::run(desk, words)).await,
            b"idempotencyids" => interruptible(desk, idempotency::run(desk, words)).await,
            b"consistencyscan" => interruptible(desk, scans::run(desk, words)).await,
            b"coordinators" => interruptible(desk, coordinators::run(desk, words)).await,
            b"datadistribution" => interruptible(desk, distribution::run(desk, words)).await,
            b"exclude" => interruptible(desk, exclusion::run(desk, &mut self.alarm, words)).await,
            b"expensive_data_check" => self.manage_workers(Deed::Examine, words).await,
            b"force_recovery_with_data_loss" => {
                interruptible(desk, rescue::force_recovery(desk, words)).await
            }
            b"include" => interruptible(desk, inclusion::run(desk, words)).await,
            b"kill" => self.manage_workers(Deed::Kill, words).await,
            b"lock" => interruptible(desk, locks::lock(desk, words)).await,
            b"maintenance" => interruptible(desk, maintenance::run(desk, words)).await,
            b"profile" => {
                let transaction = self.session.management()?;
                let extent = self.session.extent();
                interruptible(desk, profile::run(desk, &transaction, extent, words)).await
            }
            b"quota" => interruptible(desk, quotas::run(desk, words)).await,
            b"throttle" => interruptible(desk, throttles::run(desk, words)).await,
            b"setclass" => interruptible(desk, classes::run(desk, words)).await,
            b"snapshot" => interruptible(desk, rescue::snapshot(desk, words)).await,
            b"suspend" => self.manage_workers(Deed::Suspend, words).await,
            b"triggerddteaminfolog" => interruptible(desk, distribution::report_teams(desk)).await,
            b"metacluster" => self.manage_metacluster(words).await,
            b"tenant" => self.use_tenants(words).await,
            b"tenantgroup" => self.use_tenant_groups(words).await,
            b"createtenant" => self.manage_tenants(b"create", &words[1..]).await,
            b"deletetenant" => self.manage_tenants(b"delete", &words[1..]).await,
            b"listtenants" => self.manage_tenants(b"list", &words[1..]).await,
            b"gettenant" => self.manage_tenants(b"get", &words[1..]).await,
            b"configuretenant" => self.manage_tenants(b"configure", &words[1..]).await,
            b"renametenant" => self.manage_tenants(b"rename", &words[1..]).await,
            b"tssq" => interruptible(desk, quarantine::run(desk, words)).await,
            b"versionepoch" => interruptible(desk, versions::manage_epoch(desk, words)).await,
            name => {
                desk.warn(&unknown(name));
                Ok(Verdict::Failed)
            }
        }
    }

    async fn command(&mut self, words: &[Bytes]) -> Result<Verdict, Fault> {
        let texts: Vec<&[u8]> = words.iter().map(|word| &word[..]).collect();
        let (session, alarm) = (&mut self.session, &mut self.alarm);
        match (&texts[..], words) {
            ([b"exit" | b"quit", ..], _) => Ok(Verdict::Leave),
            ([b"help"], _) => Ok(self.help(None)),
            ([b"help", topic], _) => Ok(self.help(Some(topic))),
            ([b"help", ..], _) => {
                self.desk.tell("Usage: help [topic]\n");
                Ok(Verdict::Done)
            }
            ([b"waitconnected", ..], _) => {
                interruptible(&self.desk, self.desk.connected()).await?;
                Ok(Verdict::Done)
            }
            ([b"waitopen", ..], _) => data::wait_until_open(session).await,
            ([b"sleep", seconds], _) => self.sleep(seconds).await,
            ([b"begin"], _) => transactions::begin(session),
            ([b"commit"], _) => transactions::commit(session, alarm, None).await,
            ([b"commit", _], [_, description]) => {
                transactions::commit(session, alarm, Some(description)).await
            }
            ([b"reset"], _) => transactions::reset(session),
            ([b"rollback"], _) => Ok(transactions::roll_back(session)),
            ([b"get", _], [_, key]) => data::get(session, key).await,
            ([b"getversion"], _) => data::read_version(session).await,
            ([b"getrange", _, rest @ ..], [_, words @ ..]) if rest.len() < 3 => {
                data::get_range(session, Shown::Rows, words).await
            }
            ([b"getrangekeys", _, rest @ ..], [_, words @ ..]) if rest.len() < 3 => {
                data::get_range(session, Shown::Keys, words).await
            }
            ([b"writemode", b"on"], _) => Ok(self.switch_writes(Writes::Allowed)),
            ([b"writemode", b"off"], _) => Ok(self.switch_writes(Writes::Refused)),
            ([b"set" | b"clear" | b"clearrange", ..], _) => self.change(words).await,
            ([b"setknob", ..], [_, name, value]) => {
                knobs::set(session, alarm, name, value, None).await
            }
            ([b"setknob", ..], [_, name, value, class]) => {
                knobs::set(session, alarm, name, value, Some(class)).await
            }
            ([b"getknob", ..], [_, name]) => knobs::get(session, name, None).await,
            ([b"getknob", ..], [_, name, class]) => knobs::get(session, name, Some(class)).await,
            ([b"option", ..], _) => Ok(self.set_option(words)),
            ([b"usetenant"], _) => Ok(tenants::show(session)),
            ([b"usetenant", _], [_, name]) => tenants::enter(session, name).await,
            ([b"defaulttenant"], _) => Ok(tenants::leave(session)),
            (
                [
                    command @ (b"sleep" | b"begin" | b"commit" | b"reset" | b"rollback" | b"get"
                    | b"getversion" | b"getrange" | b"getrangekeys" | b"writemode"
                    | b"setknob" | b"getknob" | b"usetenant" | b"defaulttenant"),
                    ..,
                ],
                _,
            ) => Ok(self.misuse(command)),
            ([b"getall", ..], _) => {
                let transaction = session.transaction()?;
                let version = interruptible(&self.desk, transaction.read_version()).await?;
                interruptible(&self.desk, replicas::values(&self.desk, words, version)).await
            }
            ([b"unlock", id], _) => match Uid::parse(id) {
                Some(id) => self.unlock(id).await,
                None => Ok(Verdict::Misused),
            },
            ([b"unlock", ..], _) => Ok(Verdict::Misused),
            ([b"status", ..], _) => {
                alarm.arm_for_status();
                let shown = status::run(&self.desk, words, self.frame);
                interruptible(&self.desk, shown).await
            }
            _ => self.manage(words).await,
        }
    }
}
