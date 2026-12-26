use std::collections::BTreeMap;

use crate::text::{visible, wrapped};

const COMMANDS: &str = include_str!("manual/commands.txt");
const ESCAPING: &str = include_str!("manual/escaping.txt");
const PROGRAM: &str = include_str!("manual/program.txt");
const HIDDEN: [&str; 12] = [
    "checkall",
    "configuretenant",
    "createtenant",
    "datadistribution",
    "deletetenant",
    "expensive_data_check",
    "getall",
    "getlocation",
    "gettenant",
    "listtenants",
    "renametenant",
    "snapshot",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: &'static str,
    pub usage: &'static str,
    pub summary: &'static str,
    pub details: &'static str,
}

impl Entry {
    fn read(section: &'static str) -> Option<Self> {
        let (name, rest) = section.split_once('\n')?;
        let mut parts = rest.split("\n%%\n");
        Some(Self {
            name,
            usage: parts.next()?,
            summary: parts.next()?,
            details: parts.next()?,
        })
    }

    fn explanation(&self) -> String {
        let (first, others) = self.summary.split_at(1);
        let summary = format!("{}{others}", first.to_uppercase());
        let details = match self.details {
            "" => String::new(),
            details => format!("\n{}", wrapped(details)),
        };
        format!("\n{}\n\n{summary}.\n{details}\n", self.usage)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Documented,
    Hidden,
    Unknown,
}

pub struct Manual(BTreeMap<&'static str, Entry>);

impl Default for Manual {
    fn default() -> Self {
        let text = COMMANDS.strip_suffix('\n').unwrap_or(COMMANDS);
        let entries = text[1..].split("\n@").filter_map(Entry::read);
        Self(entries.map(|entry| (entry.name, entry)).collect())
    }
}

impl Manual {
    pub fn usage(release: &str, name: &str, cluster_file: &str) -> String {
        let options = PROGRAM.replace("{cluster_file}", cluster_file);
        format!("{release}usage: {name} [OPTIONS]\n\n{options}")
    }

    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.0.values()
    }

    pub fn entry(&self, command: &[u8]) -> Option<&Entry> {
        let name = std::str::from_utf8(command).ok()?;
        self.0.get(name)
    }

    pub fn standing(&self, command: &[u8]) -> Standing {
        let is_hidden = HIDDEN.iter().any(|name| name.as_bytes() == command);
        match (self.entry(command), is_hidden) {
            (Some(_), _) => Standing::Documented,
            (None, true) => Standing::Hidden,
            (None, false) => Standing::Unknown,
        }
    }

    pub fn overview(&self) -> String {
        let described = self.entries().filter(|entry| !entry.summary.is_empty());
        let commands: String = described
            .map(|entry| format!(" {}:\n      {}\n", entry.name, entry.summary))
            .collect();
        format!(
            "\nList of commands:\n\n{commands}\n\
             For information on a specific command, type `help <command>'.\n\
             For information on escaping keys and values, type `help escaping'.\n\
             For information on available options, type `help options'.\n\n"
        )
    }

    pub fn escaping(&self) -> &'static str {
        ESCAPING
    }

    pub fn explain(&self, topic: &[u8]) -> String {
        let entry = self.entry(topic).filter(|entry| !entry.summary.is_empty());
        entry.map_or_else(
            || format!("I don't know anything about `{}'\n", visible(topic)),
            Entry::explanation,
        )
    }
}
