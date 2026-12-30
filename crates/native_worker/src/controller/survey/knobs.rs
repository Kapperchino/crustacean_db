use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_configuration::{
    ledger::Report,
    mutation::{Annotation, Change, Mutation, Versioned},
};
use crustacean_status::json::{Array, Object};

const EVERYONE: Bytes = Bytes::from_static(b"<global>");

fn describe_mutation(mutation: &Versioned<Mutation>) -> Object {
    let Mutation { key, change, .. } = &mutation.content;
    let (kind, value) = match change {
        Change::Set(knob) => ("set", Some(&knob.text)),
        Change::Clear => ("clear", None),
    };
    Object::default()
        .with("version", mutation.version.0)
        .with("type", kind)
        .with("config_class", key.class.clone().unwrap_or(EVERYONE))
        .with("knob_name", &key.knob)
        .with_some("knob_value", value)
}

fn describe_commit(commit: &Versioned<Annotation>) -> Object {
    Object::default()
        .with("version", commit.version.0)
        .with("description", &commit.content.description)
        .with("timestamp", commit.content.timestamp)
}

pub fn describe_knobs(report: &Report) -> Object {
    let mutations = report.changes.mutations.iter().map(describe_mutation);
    let commits = report.changes.annotations.iter().map(describe_commit);
    let mut classes: BTreeMap<&Option<Bytes>, Object> = BTreeMap::new();
    report.snapshot.0.iter().for_each(|(key, knob)| {
        let knobs = classes.entry(&key.class).or_default();
        knobs.put(&key.knob, &knob.text);
    });
    let snapshot = classes
        .into_iter()
        .fold(Object::default(), |snapshot, (class, knobs)| {
            snapshot.with(class.clone().unwrap_or(EVERYONE), knobs)
        });
    Object::default()
        .with("mutations", mutations.collect::<Array>())
        .with("commits", commits.collect::<Array>())
        .with("snapshot", snapshot)
        .with("last_compacted_version", report.compacted.0)
        .with("most_recent_version", report.latest.0)
}
