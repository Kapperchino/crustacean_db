use std::collections::BTreeMap;

use super::Document;

type Tags = BTreeMap<String, Option<String>>;

pub struct Layers {
    backups: Tags,
    outgoing: Tags,
    incoming: Tags,
}

fn tags(cluster: Document<'_>, context: &str) -> Tags {
    let path = format!("layers.{context}.tags");
    let tags: Document = cluster.get(&path).ok().flatten().unwrap_or_default();
    tags.named()
        .filter(|(_, tag)| tag.get("running_backup") == Ok(Some(true)))
        .map(|(name, tag)| {
            let stream: Option<String> = tag.get("mutation_stream_id").ok().flatten();
            (name, stream.filter(|stream| !stream.is_empty()))
        })
        .collect()
}

impl Layers {
    pub fn of(cluster: Document<'_>) -> Self {
        Self {
            backups: tags(cluster, "backup"),
            outgoing: tags(cluster, "dr_backup"),
            incoming: tags(cluster, "dr_backup_dest"),
        }
    }

    pub fn summarize(&self, out: &mut String) {
        let replicating = match (self.outgoing.len(), self.incoming.len()) {
            (0, 0) => "0".into(),
            (outgoing, 0) => format!("{outgoing} as primary"),
            (0, incoming) => format!("{incoming} as secondary"),
            (outgoing, incoming) => {
                format!("{outgoing} as primary, {incoming} as secondary")
            }
        };
        *out += &format!(
            "\n\nBackup and DR:\n  Running backups        - {}\n  Running DRs            - \
             {replicating}",
            self.backups.len()
        );
    }

    pub fn describe(&self, out: &mut String) {
        *out += &list("Running backup tags", &self.backups);
        *out += &list("Running DR tags (as primary)", &self.outgoing);
        *out += &list("Running DR tags (as secondary)", &self.incoming);
    }
}

fn list(title: &str, tags: &Tags) -> String {
    let lines = tags.iter().map(|(name, stream)| {
        let stream = stream
            .as_ref()
            .map_or_else(String::new, |stream| format!(" - {stream}"));
        format!("\n  {name:<22}{stream}")
    });
    match tags.is_empty() {
        true => String::new(),
        false => format!("\n\n{title}:{}", lines.collect::<String>()),
    }
}
