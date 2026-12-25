mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Printed, Rig, Setup, frame, packet};
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    peek::{Patience, Reply, Scope},
    peek_stream::{PeekStream, Receiver},
    sessions::Handoff,
};
use crustacean_runtime::{
    event::Reporter,
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::FutureExt;

const TAG: Tag = Tag {
    locality: Locality(0),
    id: 0,
};

#[derive(Default)]
struct Line {
    gate: RefCell<Option<Promise<()>>>,
    replies: RefCell<Vec<Reply>>,
    ended: Cell<Option<ErrorCode>>,
    refusal: Cell<Option<Fault>>,
}

struct Listener(Rc<Line>);

impl Receiver for Listener {
    fn ready(&self) -> Operation<()> {
        match self.0.gate.borrow().as_ref() {
            Some(gate) => gate.promised().boxed_local(),
            None => Promised::settled(Ok(())).boxed_local(),
        }
    }

    fn send(&self, reply: Reply) -> Result<(), Fault> {
        match self.0.refusal.get() {
            Some(refusal) => Err(refusal),
            None => {
                self.0.replies.borrow_mut().push(reply);
                Ok(())
            }
        }
    }

    fn peer(&self) -> Bytes {
        Bytes::from_static(b"1.2.3.4:5")
    }

    fn end(&self, fault: Fault) {
        self.0.ended.set(Some(fault.code));
    }
}

fn listen(rig: &Rig, line: Rc<Line>, patience: Patience) -> TaskId {
    let stream = PeekStream {
        generation: rig.era.clone(),
        tag: TAG,
        asked: Handoff {
            begin: Version(1),
            scope: Scope::Everything,
        },
        patience,
        receiver: Box::new(Listener(line)),
    };
    TaskId::detach(
        stream
            .run()
            .map(|finished| finished.expect("streams end quietly"))
            .boxed_local(),
    )
}

fn open(patience: Patience) -> (Rig, Rc<Line>) {
    let rig = Rig::new(Setup::default());
    rig.era.marks.locality.set(Locality(0));
    let line = Rc::new(Line::default());
    listen(&rig, line.clone(), patience);
    (rig, line)
}

fn write(rig: &Rig, version: i64) {
    let framed = frame(&[TAG], &[version as u8; 40]);
    rig.era.record(Version(version), &packet(&[framed]));
    rig.era.version.set(Version(version));
}

fn bounds(line: &Line) -> Vec<(i64, i64)> {
    let replies = line.replies.borrow();
    replies
        .iter()
        .map(|reply| (reply.begin.map_or(-1, |begin| begin.0), reply.end.0))
        .collect()
}

#[test]
fn each_reply_begins_where_the_last_one_ended() {
    let (rig, line) = open(Patience::Wait);
    assert_eq!(rig.era.shared.peek_streams.get(), 1);
    write(&rig, 3);
    write(&rig, 4);
    write(&rig, 9);
    assert_eq!(bounds(&line), [(1, 4), (4, 5), (5, 10)]);
    assert!(
        line.replies
            .borrow()
            .iter()
            .all(|reply| reply.messages.length() > 40)
    );
}

#[test]
fn a_reply_waits_until_the_receiver_is_ready() {
    let (rig, line) = open(Patience::Wait);
    line.gate.replace(Some(Promise::default()));
    write(&rig, 3);
    write(&rig, 4);
    assert_eq!(bounds(&line), [(1, 4)]);
    let gate = line.gate.take().expect("the gate is shut");
    gate.settle(Ok(()));
    assert_eq!(bounds(&line), [(1, 4), (4, 5)]);
}

#[test]
fn a_refused_peek_ends_the_stream() {
    let (rig, line) = open(Patience::Refuse);
    assert_eq!(line.ended.get(), Some(ErrorCode::END_OF_STREAM));
    assert_eq!(rig.era.shared.peek_streams.get(), 0);
    assert!(line.replies.borrow().is_empty());
}

#[test]
fn a_receiver_that_refuses_a_reply_ends_the_stream_quietly() {
    let (rig, line) = open(Patience::Wait);
    write(&rig, 3);
    line.refusal
        .set(Some(Fault::genuine(ErrorCode::OPERATION_OBSOLETE)));
    write(&rig, 4);
    assert_eq!(bounds(&line), [(1, 4)]);
    assert_eq!(line.ended.get(), Some(ErrorCode::OPERATION_OBSOLETE));
    assert_eq!(rig.era.shared.peek_streams.get(), 0);
}

#[test]
fn a_receiver_that_is_never_ready_again_ends_the_stream_quietly() {
    let (rig, line) = open(Patience::Wait);
    let gate = Promise::default();
    gate.settle(Err(Fault::genuine(ErrorCode::OPERATION_OBSOLETE)));
    line.gate.replace(Some(gate));
    write(&rig, 3);
    assert_eq!(bounds(&line), [(1, 4)]);
    assert_eq!(line.ended.get(), Some(ErrorCode::OPERATION_OBSOLETE));
    assert_eq!(rig.era.shared.peek_streams.get(), 0);
}

#[test]
fn every_ended_stream_is_reported_with_its_peer() {
    let printed = |fault| Printed {
        reporter: Reporter::Host,
        fault: Some(fault),
        details: ["Tag=0:0", "PeerAddr=1.2.3.4:5", "PeerAddress=1.2.3.4:5"]
            .map(str::to_owned)
            .to_vec(),
    };
    let (refused, _) = open(Patience::Refuse);
    assert_eq!(
        refused.era.host.last(c"TLogPeekStreamEnd"),
        Some(printed(ErrorCode::END_OF_STREAM))
    );
    let rig = Rig::new(Setup::default());
    let task = listen(&rig, Rc::default(), Patience::Wait);
    assert_eq!(rig.era.host.count(c"TLogPeekStreamEnd"), 0);
    task.cancel();
    assert_eq!(
        rig.era.host.last(c"TLogPeekStreamEnd"),
        Some(printed(ErrorCode::OPERATION_CANCELLED))
    );
    assert_eq!(rig.era.shared.peek_streams.get(), 0);
}
