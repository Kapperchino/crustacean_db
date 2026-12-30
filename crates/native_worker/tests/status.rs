mod town;

use std::{collections::BTreeMap, thread, time::Duration};

use serde_json::Value;
use town::{Program, Town, eventually};

const CLASSES: [&str; 8] = [
    "stateless",
    "stateless",
    "stateless",
    "log",
    "log",
    "storage",
    "storage",
    "storage",
];
const SETTLING: Duration = Duration::from_secs(20);
const CHANGING: [&str; 4] = [
    "cluster/clients/supported_versions",
    "cluster/messages",
    "cluster/qos/throttled_tags",
    "client",
];

type Paths = BTreeMap<String, String>;

fn kind(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(_) => "number".to_owned(),
        Value::String(text) => match text.parse::<f64>() {
            Ok(_) => "digits".to_owned(),
            Err(_) => "text".to_owned(),
        },
        Value::Array(_) => "list".to_owned(),
        Value::Object(_) => "object".to_owned(),
    }
}

fn collective(path: &str) -> bool {
    ["cluster/processes", "cluster/machines"].contains(&path)
}

fn walk(value: &Value, path: &str, paths: &mut Paths) {
    paths.insert(path.to_owned(), kind(value));
    match value {
        Value::Object(members) => members.iter().for_each(|(name, member)| {
            let name = match collective(path) {
                true => "*",
                false => name,
            };
            walk(member, &format!("{path}/{name}"), paths);
        }),
        Value::Array(items) => items.iter().for_each(|item| {
            let role = item["role"].as_str().unwrap_or("*");
            walk(item, &format!("{path}/{role}"), paths);
        }),
        _ => {}
    }
}

fn described(program: Program) -> (Paths, Value) {
    let mut town = Town::gathering("coordinator", &[]);
    town.join(program, "cluster_controller");
    CLASSES.iter().enumerate().for_each(|(zone, class)| {
        let zone = format!("zone{zone}");
        town.join_with(Program::Original, class, &["--locality-zoneid", &zone]);
    });
    thread::sleep(Duration::from_secs(3));
    town.create("double ssd");
    eventually(60, "a full recovery", || {
        let status = town.status();
        let state = status["cluster"]["recovery_state"]["name"].clone();
        (state == "fully_recovered").then_some(())
    });
    town.keeps("kept", "value");
    thread::sleep(SETTLING);
    let status = town.status();
    let mut paths = Paths::new();
    walk(&status["cluster"], "cluster", &mut paths);
    (paths, status)
}

fn is_changing(path: &str) -> bool {
    CHANGING.iter().any(|changing| path.starts_with(changing))
}

#[test]
#[ignore = "needs the original programs"]
fn the_document_has_the_shape_of_the_original() {
    let ((original, model), (native, ours)) = thread::scope(|scope| {
        let original = scope.spawn(|| described(Program::Original));
        let native = scope.spawn(|| described(Program::Native));
        (original.join().unwrap(), native.join().unwrap())
    });
    println!("MESSAGES original {}", model["cluster"]["messages"]);
    println!("MESSAGES native {}", ours["cluster"]["messages"]);
    println!(
        "CONFIGURATION original {}",
        model["cluster"]["configuration"]
    );
    println!("CONFIGURATION native {}", ours["cluster"]["configuration"]);
    let missing: Vec<_> = original
        .iter()
        .filter(|(path, _)| !is_changing(path) && !native.contains_key(*path))
        .collect();
    let surplus: Vec<_> = native
        .iter()
        .filter(|(path, _)| !is_changing(path) && !original.contains_key(*path))
        .collect();
    let unlike: Vec<_> = original
        .iter()
        .filter(|(path, _)| !is_changing(path))
        .filter_map(|(path, kind)| Some((path, kind, native.get(path)?)))
        .filter(|(_, original, native)| original != native)
        .collect();
    println!("PATHS original {} native {}", original.len(), native.len());
    missing.iter().for_each(|path| println!("MISSING {path:?}"));
    surplus.iter().for_each(|path| println!("SURPLUS {path:?}"));
    unlike.iter().for_each(|path| println!("UNLIKE {path:?}"));
    assert_eq!(missing.len() + surplus.len() + unlike.len(), 0);
    assert_eq!(
        model["cluster"]["configuration"],
        ours["cluster"]["configuration"]
    );
}
