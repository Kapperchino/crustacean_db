use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    edge::Edge,
    view::{Kind, View},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Passage {
    Unread,
    Single,
    Blocked,
}

fn passage(view: &View, begin: &Edge, end: &Edge) -> Result<Passage, Fault> {
    Ok(match (view.readable()?, end.follows(begin)) {
        (None, _) | (Some(Kind::Empty), false) => Passage::Blocked,
        (Some(Kind::Empty), true) => Passage::Single,
        (Some(Kind::Unknown | Kind::Value), _) => Passage::Unread,
    })
}

fn is_unread(view: &View) -> Result<bool, Fault> {
    Ok(view.readable()? == Some(Kind::Unknown))
}

pub fn pass(view: &mut View, last: &View, mut most: i32) -> Result<i32, Fault> {
    let mut begin = view.begin()?;
    let mut end = view.end();
    let mut singles = 0;
    let mut latest = Passage::Unread;
    while latest != Passage::Blocked && most > 0 && !view.is_at(last) {
        most -= 1;
        latest = passage(view, &begin, &end)?;
        match latest {
            Passage::Blocked => {}
            Passage::Single => singles += 1,
            Passage::Unread => begin = end.clone(),
        }
        if latest != Passage::Blocked {
            view.advance()?;
            end = view.end();
        }
    }
    while !is_unread(view)? {
        view.retreat()?;
    }
    Ok(singles)
}

pub fn pass_back(view: &mut View, last: &View, mut most: i32) -> Result<i32, Fault> {
    let mut begin = view.begin()?;
    let mut end = view.end();
    let mut singles = 0;
    let mut latest = Passage::Unread;
    while latest != Passage::Blocked && most > 0 && !view.is_at(last) {
        most -= 1;
        latest = passage(view, &begin, &end)?;
        match latest {
            Passage::Blocked => {}
            Passage::Single => singles += 1,
            Passage::Unread => end = begin.clone(),
        }
        if latest != Passage::Blocked {
            view.retreat()?;
            begin = view.begin()?;
        }
    }
    while !is_unread(view)? {
        view.advance()?;
    }
    Ok(singles)
}

pub fn count(mut view: View, last: &Bytes, most: i32) -> Result<i32, Fault> {
    let mut begin = view.begin()?;
    let mut end = view.end();
    let mut singles = 0;
    let mut latest = Passage::Unread;
    while latest != Passage::Blocked && singles < most && end < *last {
        latest = passage(&view, &begin, &end)?;
        match latest {
            Passage::Blocked => {}
            Passage::Single => singles += 1,
            Passage::Unread => begin = end.clone(),
        }
        if latest != Passage::Blocked && singles < most {
            view.advance()?;
            end = view.end();
        }
    }
    Ok(singles)
}

pub fn count_back(mut view: View, most: i32) -> Result<i32, Fault> {
    let mut begin = view.begin()?;
    let mut end = view.end();
    let mut singles = 0;
    let mut latest = Passage::Unread;
    while latest != Passage::Blocked && singles < most && !begin.is_empty() {
        latest = passage(&view, &begin, &end)?;
        match latest {
            Passage::Blocked => {}
            Passage::Single => singles += 1,
            Passage::Unread => end = begin.clone(),
        }
        if latest != Passage::Blocked && singles < most {
            view.retreat()?;
            begin = view.begin()?;
        }
    }
    Ok(singles)
}
