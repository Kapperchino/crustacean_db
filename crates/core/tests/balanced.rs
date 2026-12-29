use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::balanced::{Balanced, Position};

const FELLING: &str = include_str!("felling.txt");

struct Mortal {
    id: usize,
    dead: Rc<RefCell<Vec<usize>>>,
}

impl Drop for Mortal {
    fn drop(&mut self) {
        self.dead.borrow_mut().push(self.id);
    }
}

fn key(text: &str) -> Bytes {
    Bytes::copy_from_slice(&text.parse::<u16>().unwrap().to_be_bytes())
}

fn position(key: &Bytes, begin: &Bytes, end: &Bytes) -> Position {
    match (key < begin, key < end) {
        (true, _) => Position::Before,
        (false, true) => Position::Within,
        (false, false) => Position::After,
    }
}

fn deaths(steps: &str) -> Vec<usize> {
    let dead = Rc::default();
    let mut tree = Balanced::default();
    for step in steps.split_whitespace() {
        let (kind, rest) = step.split_at(1);
        match (kind, rest.split_once([':', '-'])) {
            ("i", Some((at, id))) => tree.insert(
                key(at),
                Mortal {
                    id: id.parse().unwrap(),
                    dead: Rc::clone(&dead),
                },
            ),
            ("e", Some((begin, end))) => {
                let [begin, end] = [begin, end].map(key);
                drop(tree.carve(|key| position(key, &begin, &end)));
            }
            ("r", None) => drop(tree.remove(&key(rest))),
            ("f", None) => drop(tree.fell()),
            unknown => panic!("{unknown:?}"),
        }
        let keys: Vec<&Bytes> = tree.iter().map(|entry| entry.key).collect();
        assert!(keys.is_sorted());
    }
    drop(tree);
    dead.take()
}

#[test]
fn values_die_in_upstreams_order() {
    for line in FELLING.lines() {
        let (steps, expected) = line.split_once('=').unwrap();
        let expected: Vec<usize> = expected
            .split_whitespace()
            .map(|id| id.parse().unwrap())
            .collect();
        assert_eq!(deaths(steps), expected, "{steps}");
    }
}

#[test]
fn a_walk_starts_at_the_key_asked_for() {
    let mut tree = Balanced::default();
    ["5", "1", "9", "3", "7"]
        .iter()
        .for_each(|at| tree.insert(key(at), *at));
    let since = |at| -> Vec<&str> { tree.since(&key(at)).map(|entry| *entry.value).collect() };
    let until = |at| tree.last_until(&key(at)).map(|entry| *entry.value);
    assert_eq!(since("0"), ["1", "3", "5", "7", "9"]);
    assert_eq!(since("4"), ["5", "7", "9"]);
    assert_eq!(since("7"), ["7", "9"]);
    assert!(since("10").is_empty());
    assert_eq!(until("0"), None);
    assert_eq!(until("6"), Some("5"));
    assert_eq!(until("9"), Some("9"));
    let before = |at| tree.last_before(&key(at)).map(|entry| *entry.value);
    assert_eq!(before("1"), None);
    assert_eq!(before("9"), Some("7"));
    assert_eq!(tree.len(), 5);
    assert_eq!(tree.at_mut(&key("4")), None);
    tree.at_mut(&key("3"))
        .into_iter()
        .for_each(|value| *value = "changed");
    assert_eq!(
        tree.iter().nth(1).map(|entry| *entry.value),
        Some("changed")
    );
}
