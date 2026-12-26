use bytes::Bytes;
use crustacean_backup::database::Privilege;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::fault::Fault;

use crate::{
    commands::{
        attempts::attempt,
        tenancy::{
            Format, Listing, answer, cluster_kind, explain, numbered, refuse, shown_document,
        },
    },
    desk::{ClusterKind, Desk, Verdict},
};

const READER: &[Privilege] = &[Privilege::ReadSystemKeys];
const LIST_USAGE: &str = "Usage: tenantgroup list [BEGIN] [END] [LIMIT]

Lists the tenant groups in a cluster.
Only tenant groups in the range BEGIN - END will be printed.
An optional LIMIT can be specified to limit the number of results (default 100).
";
const GET_USAGE: &str = "Usage: tenantgroup get <NAME> [JSON]

Prints metadata associated with the given tenant group.
If JSON is specified, then the output will be in JSON format.
";
const DISORDERED: &str = "end must be larger than begin";

async fn list(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match (words.len(), Listing::of_groups(words)) {
        (4.., _) => Ok(explain(desk, LIST_USAGE)),
        (_, Err(complaint)) if complaint == DISORDERED => {
            desk.warn(&format!("ERROR: {complaint}"));
            Ok(Verdict::Failed)
        }
        (_, Err(complaint)) => Ok(refuse(desk, &complaint)),
        (_, Ok(listing)) => {
            let names = attempt(desk, READER, async |transaction| {
                let kind = cluster_kind(desk, transaction).await?;
                desk.tenant_groups(transaction, kind, &listing).await
            });
            let names = names.await?;
            match (names.is_empty(), words) {
                (false, _) => desk.tell(&numbered(names.iter().map(|name| &name[..]))),
                (true, []) => desk.tell("The cluster has no tenant groups\n"),
                (true, _) => {
                    desk.tell("The cluster has no tenant groups in the specified range\n");
                }
            }
            Ok(Verdict::Done)
        }
    }
}

fn shown(kind: ClusterKind, format: Format, document: Json) -> Option<Vec<u8>> {
    match (format, kind) {
        (Format::Json, _) => Some(shown_document("tenant_group", document)),
        (Format::Lines, ClusterKind::Management) => {
            let cluster = document.member("assigned_cluster")?;
            let name = cluster.member("printable")?.as_text()?;
            Some([b"  assigned cluster: ", name, b"\n"].concat())
        }
        (Format::Lines, _) => Some(b"The tenant group is present in the cluster\n".to_vec()),
    }
}

async fn get(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let format = Format::chosen(words.get(1..).unwrap_or_default());
    match (words.first(), format) {
        (Some(name), Some(format)) => {
            let reason = |fault: &Fault| {
                (fault.code == ErrorCode::TENANT_NOT_FOUND)
                    .then(|| "tenant group not found".to_string())
            };
            answer(desk, format, reason, async |transaction| {
                let kind = cluster_kind(desk, transaction).await?;
                let stored = desk.tenant_group(transaction, kind, name).await?;
                let stored = stored.ok_or(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))?;
                Json::read(&stored, Spelling::Bytes)
                    .ok()
                    .and_then(|document| shown(kind, format, document))
                    .ok_or_else(|| Fault::violated("a tenant group is described in JSON"))
            })
            .await
        }
        _ => Ok(explain(desk, GET_USAGE)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deed {
    List,
    Get,
}

impl Deed {
    pub fn named(word: &[u8]) -> Option<Self> {
        match word {
            b"list" => Some(Self::List),
            b"get" => Some(Self::Get),
            _ => None,
        }
    }
}

pub async fn run(desk: &impl Desk, deed: Deed, words: &[Bytes]) -> Result<Verdict, Fault> {
    match deed {
        Deed::List => list(desk, words).await,
        Deed::Get => get(desk, words).await,
    }
}
