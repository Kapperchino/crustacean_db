use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::fault::Fault;

use crate::{
    commands::{
        attempts::attempt,
        tenancy::{
            Format, Split, bounded, cluster_kind, explain, numbered, plain, refuse,
            refused_document, registration,
        },
    },
    desk::{Capacity, ClusterKind, ClusterSettings, Desk, Place, Reach, Verdict},
    number,
    text::{before_nul, printable},
};

const READER: &[Privilege] = &[Privilege::ReadSystemKeys];
const EDITOR: &[Privilege] = &[Privilege::SystemKeys, Privilege::SpecialWrites];
const PREFIXES: std::ops::RangeInclusive<i64> = 0..=32767;
const LAST_NAME: &[u8] = b"\xff";
const USUAL_COUNT: i32 = 100;
const FORCED: &[u8] = b"FORCE";
const UNCONNECTED: &str = "connection_string must be configured when registering a cluster.";

const CREATE_USAGE: &str = "Usage: metacluster create_experimental <NAME> <TENANT_ID_PREFIX>

Configures the cluster to be a management cluster in a metacluster.
NAME is an identifier used to distinguish this metacluster from other metaclusters.
TENANT_ID_PREFIX is an integer in the range [0,32767] inclusive which is prepended to all tenant ids in the metacluster.
";
const DECOMMISSION_USAGE: &str = "Usage: metacluster decommission

Converts the current cluster from a metacluster management cluster back into an
ordinary cluster. It must be called on a cluster with no registered data clusters.
";
const REGISTER_USAGE: &str =
    "Usage: metacluster register <NAME> connection_string=<CONNECTION_STRING>
[max_tenant_groups=<NUM_GROUPS>]

Adds a data cluster to a metacluster.
NAME is used to identify the cluster in future commands.
max_tenant_groups sets the maximum number of tenant groups that can be assigned
to the named data cluster.
connection_string sets the connection string for the named data cluster.
";
const REMOVE_USAGE: &str = "Usage: metacluster remove [FORCE] <NAME> 

Removes the specified data cluster from a metacluster.
If FORCE is specified, then the cluster will be detached even if it has
tenants assigned to it.
If run on a data cluster, the data cluster will remove its association
with the metacluster without modifying the management cluster. Doing so
requires the FORCE option to be set. Use of this mode is required to
repopulate a management cluster from a data cluster using the
`metacluster restore' command.
";
const RESTORE_USAGE: &str =
    "Usage: metacluster restore <NAME> [dryrun] connection_string=<CONNECTION_STRING>
<restore_known_data_cluster|repopulate_from_data_cluster> [force_join|force_reuse_tenant_id_prefix] ...

Add a restored data cluster back to a metacluster.

Use `dryrun' to report what changes a restore would make and whether any
failures would occur. Without `dryrun', the restore will modify the metacluster
with the changes required to perform the restore.

Use `restore_known_data_cluster' to add back a restored copy of a data cluster
that the metacluster is already tracking. This mode should be used if only data
clusters are being restored, and any discrepancies between the management and
data clusters will be resolved using the management cluster metadata.
If `force_join' is specified, the cluster will try to restore to a different
metacluster than it was originally registered to or with a different ID than
is associated with the given cluster name.

Use `repopulate_from_data_cluster' to rebuild a lost management cluster from the
data clusters in a metacluster. This mode should be used if the management
cluster is being restored. If any data clusters are also being restored, the
oldest data clusters should be added first before any non-recovered data
clusters. Any conflicts arising between the added data cluster and existing data
will cause the restore to fail. Before repopulating a metacluster from a data
cluster, that data cluster needs to be detached from its prior metacluster using
the `metacluster remove' command.

When repopulating a management cluster, it is expected that the new metacluster
will be configured with a different tenant ID prefix. By default, reusing the same
prefix will result in an error during the restore process. To override this behavior,
use `force_reuse_tenant_id_prefix'.
";
const CONFIGURE_USAGE: &str = "Usage: metacluster configure <NAME> <max_tenant_groups=<NUM_GROUPS>|
connection_string=<CONNECTION_STRING>> ...

Updates the configuration of the metacluster.
max_tenant_groups sets the maximum number of tenant groups that can be assigned
to the named data cluster.
connection_string sets the connection string for the named data cluster.
";
const LIST_USAGE: &str = "Usage: metacluster list [BEGIN] [END] [LIMIT]

Lists the data clusters in a metacluster.
Only cluster names in the range BEGIN - END will be printed.
An optional LIMIT can be specified to limit the number of results (default 100).
";
const GET_USAGE: &str = "Usage: metacluster get <NAME> [JSON]

Prints metadata associated with the given data cluster.
If JSON is specified, then the output will be in JSON format.
";
const STATUS_USAGE: &str = "Usage: metacluster status [JSON]

Prints metacluster metadata.
If JSON is specified, then the output will be in JSON format.
";
const ABANDONED: &str = "WARNING: the data cluster could not be updated and may still contains its
metacluster registration info. To finish removing it, FORCE remove the
data cluster directly.
";
const INDIRECT: &str = "ERROR: cannot remove a data cluster directly. To remove a data cluster,
use the `remove' command on the management cluster. To force a data cluster
to forget its metacluster association without fully removing it, use FORCE.
";
const REHEARSED: &str =
    "The restore dry run completed successfully. To perform the restore, run the same command
without the `dryrun' argument.
";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Force {
    Never,
    Always,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Authority {
    DataCluster,
    ManagementCluster,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Rehearsal {
    Real,
    Dry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Restoration<'a> {
    pub name: &'a [u8],
    pub connection: &'a [u8],
    pub authority: Authority,
    pub rehearsal: Rehearsal,
    pub joining: Force,
    pub reuse: Force,
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    Complaint(String),
    Fault(Fault),
}

impl Refusal {
    fn tell(self, desk: &impl Desk) -> Result<Verdict, Fault> {
        match self {
            Self::Complaint(complaint) => Ok(refuse(desk, &complaint)),
            Self::Fault(fault) => Err(fault),
        }
    }
}

struct Reading<'a> {
    settings: ClusterSettings<'a>,
    used: Vec<&'a [u8]>,
}

impl<'a> Reading<'a> {
    fn next(
        mut self,
        word: &'a [u8],
        check: impl Fn(&[u8]) -> Result<(), Fault>,
    ) -> Result<Self, Refusal> {
        let split = Split::of(word);
        let name = plain(split.name);
        let value = split.value.ok_or_else(|| {
            Refusal::Complaint(format!(
                "invalid configuration string `{name}'. String must specify a value using `='."
            ))
        })?;
        match (self.used.contains(&value), split.name) {
            (true, _) => Err(Refusal::Complaint(format!(
                "configuration parameter `{name}' specified more than once."
            )))?,
            (false, b"max_tenant_groups") => {
                let groups = bounded(value, 0).ok_or_else(|| {
                    let value = plain(value);
                    Refusal::Complaint(format!("invalid number of tenant groups `{value}'."))
                })?;
                self.settings.groups = Some(groups);
            }
            (false, b"connection_string") => {
                check(value).map_err(Refusal::Fault)?;
                self.settings.connection = Some(value);
            }
            (false, _) => Err(Refusal::Complaint(format!(
                "unrecognized configuration parameter `{name}'."
            )))?,
        }
        self.used.push(value);
        Ok(self)
    }
}

fn read_settings<'a>(
    words: &'a [Bytes],
    check: impl Fn(&[u8]) -> Result<(), Fault>,
) -> Result<ClusterSettings<'a>, Refusal> {
    let start = Reading {
        settings: ClusterSettings::default(),
        used: Vec::new(),
    };
    words
        .iter()
        .try_fold(start, |reading, word| reading.next(word, &check))
        .map(|reading| reading.settings)
}

fn connected<'a>(settings: &ClusterSettings<'a>) -> Result<&'a [u8], Refusal> {
    settings
        .connection
        .ok_or_else(|| Refusal::Complaint(UNCONNECTED.into()))
}

fn prefix(word: &[u8]) -> Result<i64, Fault> {
    number::leading(word)
        .filter(|number| i32::try_from(*number).is_ok())
        .ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))
}

async fn create(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, word] => {
            let prefix = prefix(word)?;
            match PREFIXES.contains(&prefix) {
                true => {
                    match desk.create_metacluster(name, prefix).await? {
                        Some(complaint) => {
                            desk.say(&[b"ERROR: ", &complaint[..], b".\n"].concat());
                        }
                        None => desk.tell("The cluster has been configured as a metacluster.\n"),
                    }
                    Ok(Verdict::Done)
                }
                false => Ok(explain(
                    desk,
                    "TENANT_ID_PREFIX must be in the range [0,32767] inclusive\n",
                )),
            }
        }
        _ => Ok(explain(desk, CREATE_USAGE)),
    }
}

async fn decommission(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [] => {
            desk.decommission_metacluster().await?;
            desk.tell("The cluster is no longer a metacluster.\n");
            Ok(Verdict::Done)
        }
        _ => Ok(explain(desk, DECOMMISSION_USAGE)),
    }
}

async fn register(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, options @ ..] if !options.is_empty() => {
            let settings = read_settings(options, |text| desk.check_connection(text));
            let settings = settings.and_then(|settings| connected(&settings).map(|_| settings));
            match settings {
                Err(refusal) => refusal.tell(desk),
                Ok(settings) => {
                    desk.register_cluster(name, &settings).await?;
                    let name = printable(name);
                    desk.tell(&format!("The cluster `{name}' has been added\n"));
                    Ok(Verdict::Done)
                }
            }
        }
        _ => Ok(explain(desk, REGISTER_USAGE)),
    }
}

async fn detach(desk: &impl Desk, name: &[u8], force: Force) -> Result<Verdict, Fault> {
    let kind = attempt(desk, READER, async |transaction| {
        let kind = cluster_kind(desk, transaction).await?;
        transaction.commit().await?;
        Ok(kind)
    })
    .await?;
    let shown = printable(name);
    match (kind, force) {
        (ClusterKind::Data, Force::Never) if name == FORCED => {
            Ok(explain(desk, "ERROR: a cluster name must be specified.\n"))
        }
        (ClusterKind::Data, Force::Never) => Ok(explain(desk, INDIRECT)),
        _ => {
            let reach = desk.remove_cluster(name, kind, force).await?;
            match (kind, reach) {
                (ClusterKind::Management, _) => {
                    desk.tell(&format!("The cluster `{shown}' has been removed\n"));
                    if reach == Reach::ManagementOnly {
                        desk.tell(ABANDONED);
                    }
                    Ok(Verdict::Done)
                }
                (_, Reach::ManagementOnly) => {
                    Err(Fault::violated("a data cluster forgets its metacluster"))
                }
                (_, Reach::Everywhere) => {
                    desk.tell(&format!(
                        "The cluster `{shown}' has removed its association with its metacluster.\nThe metacluster has not been modified.\n"
                    ));
                    Ok(Verdict::Done)
                }
            }
        }
    }
}

async fn remove(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name] => detach(desk, name, Force::Never).await,
        [force, name] if force == FORCED => detach(desk, name, Force::Always).await,
        _ => Ok(explain(desk, REMOVE_USAGE)),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Wish<'a> {
    name: &'a [u8],
    settings: &'a [Bytes],
    mode: &'a [u8],
    rehearsal: Rehearsal,
    joining: Force,
    reuse: Force,
}

impl<'a> Wish<'a> {
    fn read(words: &'a [Bytes]) -> Option<Self> {
        let is_force =
            |word: &&Bytes| *word == "force_join" || *word == "force_reuse_tenant_id_prefix";
        let forces = words.iter().rev().take_while(is_force).count();
        let (words, forces) = words.split_at(words.len() - forces);
        let force = |name: &str| match forces.iter().any(|word| word == name) {
            true => Force::Always,
            false => Force::Never,
        };
        let (rehearsal, name, settings, mode) = match words {
            [name, dry, settings, mode] if dry == "dryrun" => {
                Some((Rehearsal::Dry, name, settings, mode))
            }
            [name, settings, mode] if settings != "dryrun" => {
                Some((Rehearsal::Real, name, settings, mode))
            }
            _ => None,
        }?;
        Some(Self {
            name,
            settings: std::slice::from_ref(settings),
            mode,
            rehearsal,
            joining: force("force_join"),
            reuse: force("force_reuse_tenant_id_prefix"),
        })
    }

    fn authority(&self) -> Option<Authority> {
        match self.mode {
            b"restore_known_data_cluster" => Some(Authority::ManagementCluster),
            b"repopulate_from_data_cluster" => Some(Authority::DataCluster),
            _ => None,
        }
    }
}

fn listed(messages: &[Bytes]) -> Vec<u8> {
    let line = |(index, message): (usize, &Bytes)| {
        [format!("  {}. ", index + 1).as_bytes(), message, b"\n"].concat()
    };
    let title = b"\nThe restore reported the following messages:\n\n".to_vec();
    let lines = messages.iter().enumerate().map(line);
    [title].into_iter().chain(lines).flatten().collect()
}

async fn carry_out(desk: &impl Desk, restoration: Restoration<'_>) -> Result<Verdict, Fault> {
    let restored = desk.restore_cluster(&restoration).await?;
    let report = match &restored.messages[..] {
        [] => Vec::new(),
        messages => listed(messages),
    };
    match restored.outcome {
        Err(fault) => {
            let code = fault.code.0;
            let reason = desk.reason(fault);
            desk.warn(&format!("ERROR: {reason} ({code})\n"));
            desk.complain(&report);
            Ok(Verdict::Failed)
        }
        Ok(()) => {
            desk.say(&report);
            if !report.is_empty() {
                desk.tell("\n");
            }
            match restoration.rehearsal {
                Rehearsal::Dry => desk.tell(REHEARSED),
                Rehearsal::Real => {
                    let name = printable(restoration.name);
                    desk.tell(&format!("The cluster `{name}' has been restored\n"));
                }
            }
            Ok(Verdict::Done)
        }
    }
}

async fn restore(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let is_sized = (3..=6).contains(&words.len());
    match Wish::read(words).filter(|_| is_sized) {
        None => Ok(explain(desk, RESTORE_USAGE)),
        Some(wish) => {
            let settings = read_settings(wish.settings, |text| desk.check_connection(text));
            let connection = settings.and_then(|settings| connected(&settings));
            match (connection, wish.authority()) {
                (Err(refusal), _) => refusal.tell(desk),
                (Ok(_), None) => {
                    let mode = printable(wish.mode);
                    Ok(refuse(desk, &format!("unrecognized restore mode `{mode}'")))
                }
                (Ok(connection), Some(authority)) => {
                    let restoration = Restoration {
                        name: wish.name,
                        connection,
                        authority,
                        rehearsal: wish.rehearsal,
                        joining: wish.joining,
                        reuse: wish.reuse,
                    };
                    carry_out(desk, restoration).await
                }
            }
        }
    }
}

async fn configure(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, options @ ..] if !options.is_empty() => {
            attempt(desk, EDITOR, async |transaction| {
                let read = read_settings(options, |text| desk.check_connection(text));
                let settings = match &read {
                    Ok(settings) => settings.clone(),
                    Err(_) => ClusterSettings::default(),
                };
                desk.configure_cluster(transaction, name, &settings).await?;
                match read {
                    Err(refusal) => refusal.tell(desk),
                    Ok(_) => {
                        transaction.commit().await?;
                        Ok(Verdict::Done)
                    }
                }
            })
            .await
        }
        _ => Ok(explain(desk, CONFIGURE_USAGE)),
    }
}

fn limit(words: &[Bytes]) -> Result<i32, String> {
    match words {
        [_, end, _, ..] => bounded(end, 0).ok_or_else(|| format!("invalid limit {}", plain(end))),
        _ => Ok(USUAL_COUNT),
    }
}

async fn list(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match (words.len(), limit(words)) {
        (4.., _) => Ok(explain(desk, LIST_USAGE)),
        (_, Err(complaint)) => Ok(refuse(desk, &complaint)),
        (count, Ok(limit)) => {
            let begin = words.first().map(|word| &word[..]).unwrap_or_default();
            let end = words.get(1).map_or(LAST_NAME, |word| &word[..]);
            let names = desk.list_clusters(begin, end, limit).await?;
            match (names.is_empty(), count) {
                (false, _) => desk.tell(&numbered(names.iter().map(|name| &name[..]))),
                (true, 0) => desk.tell("The metacluster has no registered data clusters\n"),
                (true, _) => desk.tell(
                    "The metacluster has no registered data clusters in the specified range\n",
                ),
            }
            Ok(Verdict::Done)
        }
    }
}

fn described(document: &Json) -> Option<Vec<u8>> {
    let text = |name: &str| document.member(name)?.as_text();
    let groups = |name: &str| -> Option<i64> {
        document
            .member(name)?
            .member("num_tenant_groups")?
            .as_integer()
    };
    let known = [
        ("id", text("id")?.to_vec()),
        ("connection string", text("connection_string")?.to_vec()),
        ("cluster state", text("cluster_state")?.to_vec()),
        (
            "tenant group capacity",
            groups("capacity")?.to_string().into_bytes(),
        ),
        (
            "allocated tenant groups",
            groups("allocated")?.to_string().into_bytes(),
        ),
    ];
    let line =
        |(title, value): (&str, Vec<u8>)| [b"  ", title.as_bytes(), b": ", &value, b"\n"].concat();
    Some(known.into_iter().flat_map(line).collect())
}

fn written(document: Json) -> Vec<u8> {
    [&document.pretty(Spelling::Bytes)[..], b"\n"].concat()
}

fn success() -> Json {
    Json::Text(b"success".to_vec())
}

fn settle(
    desk: &impl Desk,
    format: Format,
    answer: Result<Vec<u8>, Fault>,
) -> Result<Verdict, Fault> {
    match (answer, format) {
        (Ok(answer), _) => {
            desk.say(&answer);
            Ok(Verdict::Done)
        }
        (Err(fault), Format::Json) if fault != Fault::CANCELLED => {
            desk.say(&refused_document(&desk.reason(fault)));
            Ok(Verdict::Failed)
        }
        (Err(fault), _) => Err(fault),
    }
}

async fn describe(desk: &impl Desk, name: &[u8], format: Format) -> Result<Vec<u8>, Fault> {
    let stored = desk.cluster(name).await?;
    let unclear = || Fault::violated("a data cluster is described in JSON");
    let document = Json::read(&stored, Spelling::Bytes).map_err(|_| unclear())?;
    match format {
        Format::Lines => described(&document).ok_or_else(unclear),
        Format::Json => Ok(written(Json::object([
            ("cluster", document),
            ("type", success()),
        ]))),
    }
}

async fn get(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let format = Format::chosen(words.get(1..).unwrap_or_default());
    match (words.first(), format) {
        (Some(name), Some(format)) => settle(desk, format, describe(desk, name, format).await),
        _ => Ok(explain(desk, GET_USAGE)),
    }
}

fn summary(kind: &'static str, metacluster: Option<Json>) -> Vec<u8> {
    let kind = ("cluster_type", Json::Text(kind.into()));
    let ending = ("type", success());
    written(match metacluster {
        None => Json::object([kind, ending]),
        Some(metacluster) => Json::object([kind, ("metacluster", metacluster), ending]),
    })
}

fn management_lines(capacity: &Capacity) -> Vec<u8> {
    let Capacity {
        clusters,
        groups,
        allocated,
    } = capacity;
    format!(
        "  number of data clusters: {clusters}\n  tenant group capacity: {groups}\n  allocated tenant groups: {allocated}\n"
    )
    .into_bytes()
}

fn management_document(name: &[u8], capacity: &Capacity) -> Vec<u8> {
    let whole = |number: i32| Json::Integer(number.into());
    let usage = |groups: i32| Json::object([("num_tenant_groups", whole(groups))]);
    let metacluster = Json::object([
        ("allocated", usage(capacity.allocated)),
        ("capacity", usage(capacity.groups)),
        ("data_clusters", whole(capacity.clusters)),
        ("metacluster_name", Json::Text(name.to_vec())),
    ]);
    summary("metacluster_management", Some(metacluster))
}

fn data_lines(cluster: &[u8], metacluster: &[u8]) -> Vec<u8> {
    [
        &b"This cluster \""[..],
        before_nul(cluster),
        b"\" is a data cluster within the metacluster named \"",
        before_nul(metacluster),
        b"\"\n",
    ]
    .concat()
}

async fn summarize<D: Desk>(desk: &D, format: Format) -> Result<Vec<u8>, Fault> {
    let transaction = desk.begin(Place::Cluster);
    READER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let known = registration(desk, &transaction).await?;
    match (known.kind, format) {
        (ClusterKind::Standalone, Format::Json) => Ok(summary("standalone", None)),
        (ClusterKind::Standalone, Format::Lines) => {
            Ok(b"This cluster is not part of a metacluster\n".to_vec())
        }
        (ClusterKind::Data, Format::Json) => {
            let name = Json::Text(known.metacluster.to_vec());
            let metacluster = Json::object([("metacluster_name", name)]);
            Ok(summary("metacluster_data", Some(metacluster)))
        }
        (ClusterKind::Data, Format::Lines) => Ok(data_lines(&known.cluster, &known.metacluster)),
        (ClusterKind::Management, format) => {
            let capacity = desk.metacluster_capacity(&transaction).await?;
            Ok(match format {
                Format::Json => management_document(&known.metacluster, &capacity),
                Format::Lines => management_lines(&capacity),
            })
        }
    }
}

async fn status(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let format = match words {
        [] => Some(Format::Lines),
        [_] => Some(Format::Json),
        _ => None,
    };
    match format {
        Some(format) => settle(desk, format, summarize(desk, format).await),
        None => Ok(explain(desk, STATUS_USAGE)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deed {
    Create,
    Decommission,
    Register,
    Remove,
    Restore,
    Configure,
    List,
    Get,
    Status,
}

impl Deed {
    pub fn named(word: &[u8]) -> Option<Self> {
        match word {
            b"create_experimental" => Some(Self::Create),
            b"decommission" => Some(Self::Decommission),
            b"register" => Some(Self::Register),
            b"remove" => Some(Self::Remove),
            b"restore" => Some(Self::Restore),
            b"configure" => Some(Self::Configure),
            b"list" => Some(Self::List),
            b"get" => Some(Self::Get),
            b"status" => Some(Self::Status),
            _ => None,
        }
    }
}

pub async fn run(desk: &impl Desk, deed: Deed, words: &[Bytes]) -> Result<Verdict, Fault> {
    match deed {
        Deed::Create => create(desk, words).await,
        Deed::Decommission => decommission(desk, words).await,
        Deed::Register => register(desk, words).await,
        Deed::Remove => remove(desk, words).await,
        Deed::Restore => restore(desk, words).await,
        Deed::Configure => configure(desk, words).await,
        Deed::List => list(desk, words).await,
        Deed::Get => get(desk, words).await,
        Deed::Status => status(desk, words).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(text: &str) -> Vec<Bytes> {
        let word = |word: &str| Bytes::copy_from_slice(word.as_bytes());
        text.split(' ').map(word).collect()
    }

    fn checked(text: &[u8]) -> Result<(), Fault> {
        match text.contains(&b'@') {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID)),
        }
    }

    #[test]
    fn settings_are_read_until_the_first_mistake() {
        let good = words("max_tenant_groups=5 connection_string=a:b@c max_tenant_groups=7");
        let settings = ClusterSettings {
            connection: Some(b"a:b@c"),
            groups: Some(7),
        };
        assert_eq!(read_settings(&good, checked), Ok(settings));
        let complaints = [
            (
                "x",
                "invalid configuration string `x'. String must specify a value using `='.",
            ),
            (
                "max_tenant_groups=5 connection_string=5",
                "configuration parameter `connection_string' specified more than once.",
            ),
            (
                "max_tenant_groups=-1",
                "invalid number of tenant groups `-1'.",
            ),
            ("other=1", "unrecognized configuration parameter `other'."),
        ];
        for (text, complaint) in complaints {
            let refusal = Refusal::Complaint(complaint.into());
            assert_eq!(read_settings(&words(text), checked), Err(refusal));
        }
        let invalid = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);
        let bad = words("connection_string=x other=1");
        assert_eq!(read_settings(&bad, checked), Err(Refusal::Fault(invalid)));
    }

    #[test]
    fn a_restore_names_its_mode_and_forces() {
        let text = "one dryrun c=1 repopulate_from_data_cluster force_join";
        let dry = words(text);
        let wish = Wish::read(&dry).unwrap();
        assert_eq!(wish.authority(), Some(Authority::DataCluster));
        assert_eq!(wish.settings, &dry[2..3]);
        assert_eq!(wish.rehearsal, Rehearsal::Dry);
        assert_eq!([wish.joining, wish.reuse], [Force::Always, Force::Never]);
        let real = words("one c=1 restore_known_data_cluster");
        let wish = Wish::read(&real).unwrap();
        assert_eq!(wish.authority(), Some(Authority::ManagementCluster));
        assert_eq!(wish.rehearsal, Rehearsal::Real);
        for text in [
            "one dryrun c=1",
            "force_join force_join force_join",
            "one c=1",
        ] {
            assert_eq!(Wish::read(&words(text)), None);
        }
    }

    #[test]
    fn the_limit_is_read_from_the_end() {
        assert_eq!(limit(&words("a b")), Ok(USUAL_COUNT));
        assert_eq!(limit(&words("a 5 x")), Ok(5));
        assert_eq!(limit(&words("a b 5")), Err("invalid limit b".into()));
    }
}
