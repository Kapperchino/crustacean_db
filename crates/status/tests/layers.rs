use bytes::Bytes;
use crustacean_runtime::codec::Coded;
use crustacean_status::layers::{Horizon, Tree, Value};

fn tree<const N: usize>(entries: [(&'static str, Value); N]) -> Tree {
    entries
        .into_iter()
        .map(|(name, value)| (Bytes::from_static(name.as_bytes()), value))
        .collect()
}

fn text(text: &'static str) -> Value {
    Value::Text(Bytes::from_static(text.as_bytes()))
}

fn operation(name: &'static str, value: Value) -> Value {
    Value::Tree(tree([(name, value)]))
}

fn dated(value: &'static str, version: i64) -> Value {
    Value::Tree(tree([
        ("$expires", text(value)),
        ("version", Value::Whole(version)),
    ]))
}

fn cleaned<const N: usize>(documents: [Tree; N]) -> Tree {
    let horizon = Horizon(100);
    let merged = documents
        .into_iter()
        .fold(Tree::new(), |mut all, document| {
            horizon.merge(&mut all, document);
            all
        });
    horizon.clean(merged)
}

#[test]
fn operators_reduce_to_plain_values() {
    let first = tree([
        ("bytes", operation("$sum", Value::Whole(2))),
        ("rate", operation("$max", Value::Whole(2))),
        ("old", dated("gone", 50)),
        ("new", dated("kept", 150)),
        (
            "seen",
            operation("$count_keys", Value::Tree(tree([("x", Value::Null)]))),
        ),
    ]);
    let second = tree([
        ("bytes", operation("$sum", Value::Whole(3))),
        ("rate", operation("$max", Value::Real(2.5))),
        (
            "seen",
            operation("$count_keys", Value::Tree(tree([("y", Value::Null)]))),
        ),
    ]);
    let expected = tree([
        ("bytes", Value::Whole(5)),
        ("rate", Value::Real(2.5)),
        ("new", text("kept")),
        ("seen", Value::Whole(2)),
    ]);
    assert_eq!(cleaned([first, second]), expected);
}

#[test]
fn signed_and_unsigned_numbers_conflict() {
    let first = tree([("n", Value::Whole(5))]);
    let second = tree([("n", Value::Unsigned(5))]);
    let expected = tree([(
        "n",
        Value::Tree(tree([
            ("ERROR", text("Values do not match.")),
            ("a", Value::Whole(5)),
            ("b", Value::Unsigned(5)),
        ])),
    )]);
    assert_eq!(cleaned([first, second]), expected);
}

#[test]
fn values_survive_the_wire() {
    let value = Value::List(vec![
        dated("x", 7),
        Value::Unsigned(u64::MAX),
        Value::Real(0.5),
        Value::Flag(true),
        Value::Null,
    ]);
    let mut wire = Vec::new();
    value.write(&mut wire);
    assert_eq!(Value::read(&mut Bytes::from(wire)).unwrap(), value);
}
