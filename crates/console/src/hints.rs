use bytes::Bytes;
use crustacean_options::line::{Dialect, Ending, Line};

use crate::manual::Manual;

const MALFORMED: &str = " {malformed escape sequence}";

type Hints = &'static [&'static str];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cursor {
    Inside,
    Between,
}

const THROTTLE_ON: Hints = &[
    "tag",
    "<TAG>",
    "[RATE]",
    "[DURATION]",
    "[default|immediate|batch]",
];
const RESTORE: Hints = &[
    "<NAME>",
    "[dryrun]",
    "connection_string=<CONNECTION_STRING>",
    "<restore_known_data_cluster|repopulate_from_data_cluster>",
    "[force_join|force_reuse_tenant_id_prefix]",
];
const RANGE_OPTIONS: Hints = &[
    "<BEGINKEY>",
    "<ENDKEY>",
    "[default]",
    "[replication <N>]",
    "[teamID <N>]",
];
const PAGE: Hints = &["[BEGIN]", "[END]", "[LIMIT]"];
const NAMED: Hints = &["<NAME>", "[JSON]"];

fn from(hints: Hints, first: usize) -> Vec<&'static str> {
    hints.iter().skip(first).copied().collect()
}

pub fn hint(manual: &Manual, text: &[u8]) -> Option<String> {
    let line = Line::parse(Dialect::Shell, text);
    let words = line.statements.last().filter(|words| !words.is_empty())?;
    let cursor = match text.last() {
        Some(b' ') => Cursor::Between,
        _ => Cursor::Inside,
    };
    match (line.ending, text.last()) {
        (Ending::Malformed, Some(b'\\')) => described(manual, words, words.len() + 1, cursor),
        (Ending::Malformed, _) => Some(MALFORMED.into()),
        (Ending::Whole | Ending::Unclosed, _) => described(manual, words, words.len(), cursor),
    }
}

fn described(manual: &Manual, words: &[Bytes], finished: usize, cursor: Cursor) -> Option<String> {
    let words: Vec<&[u8]> = words.iter().map(|word| &word[..]).collect();
    let hints = match words[0] {
        b"metacluster" => particular(metacluster(&words, cursor)),
        b"rangeconfig" => particular(range_options(&words)),
        b"tenant" => particular(tenant(&words)),
        b"tenantgroup" => particular(tenant_group(&words)),
        b"throttle" => particular(throttle(&words, cursor)),
        command => manual
            .entry(command)
            .map(|entry| usage(entry.usage, finished)),
    }?;
    let lead = match cursor {
        Cursor::Inside => " ",
        Cursor::Between => "",
    };
    let hints = hints.iter().map(|hint| format!("{hint} "));
    Some(format!("{lead}{}", hints.collect::<String>()))
}

fn particular(hints: Vec<&'static str>) -> Option<Vec<String>> {
    (!hints.is_empty()).then(|| hints.into_iter().map(String::from).collect())
}

fn usage(usage: &str, finished: usize) -> Vec<String> {
    let line = Line::parse(Dialect::Shell, usage.as_bytes());
    let words = line.statements.into_iter().last().unwrap_or_default();
    let words = words.into_iter().skip(finished);
    words
        .map(|word| String::from_utf8_lossy(&word).into())
        .collect()
}

fn throttle(words: &[&[u8]], cursor: Cursor) -> Vec<&'static str> {
    let position = words.len() - 1;
    match (words, cursor) {
        ([_], _) => vec!["<on|off|enable auto|disable auto|list>", "[ARGS]"],
        ([_, b"on"], _) => from(THROTTLE_ON, 0),
        ([_, b"on", _], Cursor::Inside) => from(THROTTLE_ON, 1),
        ([_, b"on", b"tag", ..], _) if position < 6 => from(THROTTLE_ON, position - 1),
        ([_, b"on", ..], _) => vec![],
        ([_, b"off", .., b"tag"], _) => vec!["<TAG>"],
        ([_, b"off", rest @ ..], _) => Release::read(rest).map_or_else(Vec::new, Release::hints),
        ([_, b"enable" | b"disable"], _) => vec!["auto"],
        ([_, b"list"], _) => vec!["[throttled|recommended|all]", "[LIMITS]"],
        ([_, b"list", b"throttled" | b"recommended" | b"all"], _) => vec!["[LIMITS]"],
        ([_, b"list", ..], _) => vec![],
        ([_, _], Cursor::Inside) => vec!["[ARGS]"],
        _ => vec![],
    }
}

#[derive(Clone, Copy, Default)]
struct Release {
    kind: Option<&'static str>,
    tag: Option<&'static str>,
    priority: Option<&'static str>,
}

impl Release {
    fn unspecified() -> Self {
        Self {
            kind: Some("[all|auto|manual]"),
            tag: Some("[tag <TAG>]"),
            priority: Some("[default|immediate|batch]"),
        }
    }

    fn read(words: &[&[u8]]) -> Option<Self> {
        match words {
            [] => Some(Self::unspecified()),
            [b"all" | b"auto" | b"manual", rest @ ..] => Some(Self {
                kind: None,
                ..Self::read(rest)?
            }),
            [b"default" | b"immediate" | b"batch", rest @ ..] => Some(Self {
                priority: None,
                ..Self::read(rest)?
            }),
            [b"tag", _, rest @ ..] => Some(Self {
                tag: None,
                ..Self::read(rest)?
            }),
            _ => None,
        }
    }

    fn hints(self) -> Vec<&'static str> {
        let hints = [self.kind, self.tag, self.priority];
        hints.into_iter().flatten().collect()
    }
}

fn tenant(words: &[&[u8]]) -> Vec<&'static str> {
    let given = words.len().saturating_sub(2);
    match words {
        [_] => vec![
            "<create|delete|deleteId|list|get|getId|configure|rename>",
            "[ARGS]",
        ],
        [_, b"create", ..] => from(
            &[
                "<NAME>",
                "[tenant_group=<TENANT_GROUP>]",
                "[assigned_cluster=<CLUSTER_NAME>]",
            ],
            given,
        ),
        [_, b"delete", ..] => from(&["<NAME>"], given),
        [_, b"deleteId", ..] => from(&["<ID>"], given),
        [_, b"list", ..] => from(
            &[
                "[BEGIN]",
                "[END]",
                "[limit=LIMIT]",
                "[offset=OFFSET]",
                "[state=<STATE1>,<STATE2>,...]",
            ],
            given,
        ),
        [_, b"get", ..] => from(NAMED, given),
        [_, b"getId", ..] => from(&["<ID>", "[JSON]"], given),
        [_, b"configure"] | [_, b"configure", _] => from(
            &[
                "<TENANT_NAME>",
                "<[unset] tenant_group[=<GROUP_NAME>]>",
                "[ignore_capacity_limit]",
            ],
            given,
        ),
        [_, b"configure", _, unset, ..] if b"unset".starts_with(unset) => from(
            &["<tenant_group[=<GROUP_NAME>]>", "[ignore_capacity_limit]"],
            given - 2,
        ),
        [_, b"configure", _, _] => vec!["[ignore_capacity_limit]"],
        [_, b"rename", ..] => from(&["<OLD_NAME>", "<NEW_NAME>"], given),
        [_, b"lock", ..] => from(&["<NAME>", "[w|rw]", "[UID]"], given),
        [_, b"unlock", ..] => from(&["<NAME>", "<UID>"], given),
        _ => vec![],
    }
}

fn tenant_group(words: &[&[u8]]) -> Vec<&'static str> {
    let given = words.len().saturating_sub(2);
    match words {
        [_] => vec!["<list|get>", "[ARGS]"],
        [_, b"list", ..] => from(PAGE, given),
        [_, b"get", ..] => from(NAMED, given),
        _ => vec![],
    }
}

fn metacluster(words: &[&[u8]], cursor: Cursor) -> Vec<&'static str> {
    let given = words.len().saturating_sub(2);
    let last = RESTORE.len() - 1;
    match (words, cursor) {
        ([_], _) => vec![
            "<create_experimental|decommission|register|remove|restore|configure|list|get|status>",
            "[ARGS]",
        ],
        ([_, b"create_experimental", ..], _) => from(&["<NAME>", "<TENANT_ID_PREFIX>"], given),
        ([_, b"register", ..], _) => from(
            &[
                "<NAME>",
                "connection_string=<CONNECTION_STRING>",
                "[max_tenant_groups=<NUM_GROUPS>]",
            ],
            given,
        ),
        ([_, b"remove"], _) => vec!["[FORCE]", "<NAME>"],
        ([_, b"remove", b"FORCE"], _) => vec!["<NAME>"],
        ([_, b"remove", force], Cursor::Inside) if b"FORCE".starts_with(force) => vec!["<NAME>"],
        ([_, b"restore"] | [_, b"restore", _], _) => from(RESTORE, given),
        ([_, b"restore", ..], _) if given > 5 => vec![],
        ([_, b"restore", _, rehearsal, ..], _) if b"dryrun".starts_with(rehearsal) => {
            from(RESTORE, given.min(last))
        }
        ([_, b"restore", ..], _) if given > 4 => vec![],
        ([_, b"restore", ..], _) => from(RESTORE, (given + 1).min(last)),
        ([_, b"configure", ..], _) => from(
            &[
                "<NAME>",
                "<max_tenant_groups=<NUM_GROUPS>|connection_string=<CONNECTION_STRING>>",
            ],
            given.min(1),
        ),
        ([_, b"list", ..], _) => from(PAGE, given),
        ([_, b"get", ..], _) => from(NAMED, given),
        ([_, b"status"], _) => vec!["[JSON]"],
        _ => vec![],
    }
}

fn range_options(words: &[&[u8]]) -> Vec<&'static str> {
    match words {
        [_] => vec!["<show|set|update>", "[ARGS]"],
        [_, b"show"] => vec!["[includeDefault]"],
        [_, b"set" | b"update", ..] => from(RANGE_OPTIONS, words.len().min(4) - 2),
        _ => vec![],
    }
}
