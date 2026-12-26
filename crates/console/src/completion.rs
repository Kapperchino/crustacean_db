use bytes::Bytes;
use crustacean_options::line::{Dialect, Ending, Line};

use crate::{manual::Manual, switches::Catalogue};

const HELP_TOPICS: [&str; 2] = ["escaping", "options"];
const STATES: Choices = &["on", "off"];
const JSON: Choices = &["JSON"];
const CONNECTION: Choices = &["connection_string="];
const RECOVERY: Choices = &["restore_known_data_cluster", "repopulate_from_data_cluster"];
const FORCING: Choices = &["force_join", "force_reuse_tenant_id_prefix"];
const CONFIGURATION: Choices = &[
    "new",
    "single",
    "double",
    "triple",
    "three_data_hall",
    "three_datacenter",
    "ssd",
    "ssd-1",
    "ssd-2",
    "memory",
    "memory-1",
    "memory-2",
    "memory-radixtree-beta",
    "commit_proxies=",
    "grv_proxies=",
    "logs=",
    "resolvers=",
    "perpetual_storage_wiggle=",
    "perpetual_storage_wiggle_locality=",
    "perpetual_storage_wiggle_engine=",
    "storage_migration_type=",
    "tenant_mode=",
    "blob_granules_enabled=",
    "encryption_at_rest_mode=",
];

type Choices = &'static [&'static str];

struct Unfinished {
    before: Vec<u8>,
    word: Bytes,
    finished: usize,
}

impl Unfinished {
    fn read(text: &[u8], line: &Line, words: &[Bytes]) -> Self {
        match (words, text.last()) {
            ([.., word], Some(last)) if *last != b' ' => {
                let end = line.text.len() - word.len();
                let start = (0..=end)
                    .rev()
                    .find(|start| line.text[*start..].starts_with(word));
                Self {
                    before: line.text[..start.unwrap_or(line.text.len())].into(),
                    word: word.clone(),
                    finished: words.len() - 1,
                }
            }
            _ => Self {
                before: text.into(),
                word: Bytes::new(),
                finished: words.len(),
            },
        }
    }

    fn matching<'a>(
        &self,
        before: &[u8],
        choices: impl IntoIterator<Item = &'a str>,
    ) -> Vec<Vec<u8>> {
        let known = until_zero(&self.word);
        let choices = choices.into_iter();
        choices
            .filter(|choice| choice.as_bytes().starts_with(known))
            .map(|choice| [until_zero(before), choice.as_bytes(), b" "].concat())
            .collect()
    }
}

fn until_zero(text: &[u8]) -> &[u8] {
    text.split(|byte| *byte == 0).next().unwrap_or_default()
}

pub fn completions(manual: &Manual, catalogue: &Catalogue, text: &[u8]) -> Vec<Vec<u8>> {
    let line = Line::parse(Dialect::Shell, text);
    match (line.ending, line.statements.last()) {
        (Ending::Whole, Some(words)) => {
            let unfinished = Unfinished::read(text, &line, words);
            complete(manual, catalogue, words, &unfinished)
        }
        (Ending::Unclosed | Ending::Malformed, _) | (Ending::Whole, None) => vec![],
    }
}

fn complete(
    manual: &Manual,
    catalogue: &Catalogue,
    words: &[Bytes],
    unfinished: &Unfinished,
) -> Vec<Vec<u8>> {
    let commands = manual.entries().map(|entry| entry.name);
    let words: Vec<&[u8]> = words.iter().map(|word| &word[..]).collect();
    let before = &unfinished.before[..];
    match (words.first().copied(), unfinished.finished) {
        (None, _) | (Some(_), 0) => unfinished.matching(b"", commands),
        (Some(b"help"), 1) => unfinished.matching(b"help ", commands.chain(HELP_TOPICS)),
        (Some(b"option"), 1) | (Some(b"writemode"), 1) => {
            unfinished.matching(before, STATES.iter().copied())
        }
        (Some(b"option"), 2) => unfinished.matching(before, catalogue.names()),
        (Some(_), _) => unfinished.matching(before, choices(&words).iter().copied()),
    }
}

fn choices(words: &[&[u8]]) -> Choices {
    match words {
        [b"configure", ..] => CONFIGURATION,
        [b"kill", ..] => &["all", "list"],
        [b"status"] => &["minimal", "details", "json"],
        [b"metacluster", rest @ ..] => metacluster(rest),
        [b"tenant", rest @ ..] => tenant(rest),
        [b"tenantgroup"] => &["list", "get"],
        [b"tenantgroup", b"get", _] => JSON,
        [b"throttle", rest @ ..] => throttle(rest),
        _ => &[],
    }
}

fn throttle(words: &[&[u8]]) -> Choices {
    match words {
        [] => &["on tag", "off", "enable auto", "disable auto", "list"],
        [b"on"] => &["tag"],
        [b"on", _, _, _, _] => &["default", "immediate", "batch"],
        [b"off", .., b"tag"] => &[],
        [b"off", ..] => &[
            "all",
            "auto",
            "manual",
            "tag",
            "default",
            "immediate",
            "batch",
        ],
        [b"enable" | b"disable"] => &["auto"],
        [b"list"] => &["throttled", "recommended", "all"],
        [b"list", _] => &["LIMITS"],
        _ => &[],
    }
}

fn tenant(words: &[&[u8]]) -> Choices {
    match words {
        [] => &[
            "create",
            "delete",
            "deleteId",
            "list",
            "get",
            "configure",
            "rename",
            "lock",
            "unlock",
        ],
        [b"create", _] | [b"configure", _, b"unset"] => &["tenant_group="],
        [b"get" | b"getId", _] => JSON,
        [b"configure", _] => &["tenant_group=", "unset"],
        [b"configure", _, _] | [b"configure", _, b"unset", _] => &["ignore_capacity_limit"],
        [b"lock", _] => &["w", "rw"],
        _ => &[],
    }
}

fn metacluster(words: &[&[u8]]) -> Choices {
    match words {
        [] => &[
            "create_experimental",
            "decommission",
            "register",
            "remove",
            "restore",
            "configure",
            "list",
            "get",
            "status",
        ],
        [b"register" | b"configure", ..] => &["max_tenant_groups=", "connection_string="],
        [b"status"] | [b"get", _] => JSON,
        [b"remove"] => &["FORCE"],
        [b"restore", _] => &["dryrun", "connection_string="],
        [b"restore", _, b"dryrun", rest @ ..] => recovery(rest.len()),
        [b"restore", _, _, rest @ ..] => recovery(rest.len() + 1),
        _ => &[],
    }
}

fn recovery(given: usize) -> Choices {
    match given {
        0 => CONNECTION,
        1 => RECOVERY,
        2 | 3 => FORCING,
        _ => &[],
    }
}
