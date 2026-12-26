use std::{fs, io, os::unix::fs::DirBuilderExt};

use crate::journal::Journal;

const SEPARATOR: char = '/';
const HERE: &str = ".";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Links {
    Followed,
    Kept,
}

pub fn joined(directory: &str, name: &str) -> String {
    let directory = directory.trim_end_matches(SEPARATOR);
    format!("{directory}/{}", name.trim_start_matches(SEPARATOR))
}

pub fn cleaned(path: &str) -> String {
    let root = match path.starts_with(SEPARATOR) {
        true => "/",
        false => "",
    };
    let parts = path
        .split(SEPARATOR)
        .filter(|part| !matches!(*part, "" | HERE));
    let parts = parts.fold(Vec::new(), |mut parts: Vec<&str>, part| {
        match (part, parts.last(), root) {
            ("..", Some(last), _) if *last != ".." => {
                parts.pop();
            }
            ("..", _, "/") => {}
            _ => parts.push(part),
        }
        parts
    });
    match format!("{root}{}", parts.join("/")) {
        path if path.is_empty() => HERE.into(),
        path => path,
    }
}

pub fn popped(path: &str) -> &str {
    let whole = path.trim_end_matches(SEPARATOR);
    let above = whole.rfind(SEPARATOR).map(|at| &whole[..=at]);
    match (above, path.starts_with(SEPARATOR)) {
        (Some(above), _) => {
            let end = above.trim_end_matches(SEPARATOR).len() + 1;
            &above[..end]
        }
        (None, true) => "/",
        (None, false) => "",
    }
}

pub fn real(path: &str) -> io::Result<String> {
    let found = fs::canonicalize(path)?;
    Ok(found.to_string_lossy().into_owned())
}

pub fn absolute(journal: &Journal, path: &str, links: Links) -> Option<String> {
    match (path, links) {
        ("", _) => None,
        (path, Links::Kept) if path.starts_with(['/', '~']) => Some(cleaned(path)),
        (path, Links::Kept) => {
            let here = absolute(journal, HERE, Links::Followed).unwrap_or_default();
            Some(cleaned(&joined(&here, path)))
        }
        (path, Links::Followed) => {
            real(path).map_or_else(|error| resolved_above(journal, path, &error), Some)
        }
    }
}

fn resolved_above(journal: &Journal, path: &str, error: &io::Error) -> Option<String> {
    let above = popped(path);
    let name = &path[above.len()..];
    let is_missing = error.raw_os_error() == Some(libc::ENOENT) && path != HERE;
    let above = match (is_missing, above, name.starts_with('~')) {
        (false, _, _) | (true, "", true) => None,
        (true, "", false) => Some(HERE),
        (true, above, _) => Some(above),
    };
    match above {
        Some(above) => {
            let above = absolute(journal, above, Links::Followed)?;
            Some(cleaned(&joined(&above, name)))
        }
        None => {
            let text = format!("Unable to get real path for {path}");
            journal.blame_on(error, "realpath", &text);
            None
        }
    }
}

pub fn parent(journal: &Journal, path: &str, links: Links) -> String {
    let path = absolute(journal, path, links).unwrap_or_default();
    popped(&path).into()
}

pub fn make_directories(path: &str) -> io::Result<()> {
    let ends = path
        .match_indices(SEPARATOR)
        .map(|(at, _)| at)
        .filter(|at| (1..path.len() - 1).contains(at))
        .chain([path.len()]);
    ends.map(|end| &path[..end]).try_for_each(|directory| {
        let made = fs::DirBuilder::new().mode(0o755).create(directory);
        made.or_else(|error| match error.raw_os_error() {
            Some(libc::EEXIST) => Ok(()),
            _ => Err(error),
        })
    })
}
