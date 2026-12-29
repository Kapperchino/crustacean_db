use std::cell::RefCell;

use crustacean_core::error::ErrorCode;
use crustacean_redwood_tree::foundation::{
    Authentication, Encoding, FORMAT, Foundation, Header, Mode, Objection, Site, Wishes, World, lay,
};
use crustacean_runtime::fault::{Fault, Origin};

const ODD: World = World::Simulated {
    seed: 7,
    origin: Origin::Injected,
};
const EVEN: World = World::Simulated {
    seed: 8,
    origin: Origin::Genuine,
};

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Announced(Mode),
    Reported(Objection),
    Adopted(Mode, Encoding),
    Begun,
    Resumed,
}

struct Ground {
    header: Option<Header>,
    wishes: Wishes,
    steps: RefCell<Vec<Step>>,
}

impl Ground {
    fn note(&self, step: Step) {
        self.steps.borrow_mut().push(step);
    }
}

impl Site for Ground {
    fn header(&self) -> Result<Option<Header>, Fault> {
        Ok(self.header)
    }
    fn wishes(&self) -> Wishes {
        self.wishes
    }
    fn announce(&self, mode: Mode) {
        self.note(Step::Announced(mode));
    }
    fn report(&self, objection: Objection) {
        self.note(Step::Reported(objection));
    }
    fn adopt(&self, mode: Mode, encoding: Encoding) -> Result<(), Fault> {
        self.note(Step::Adopted(mode, encoding));
        Ok(())
    }
    fn begin(&self) {
        self.note(Step::Begun);
    }
    fn resume(&self) -> Result<(), Fault> {
        self.note(Step::Resumed);
        Ok(())
    }
}

const PLAIN: Wishes = Wishes {
    mode: Some(Mode::Disabled),
    encoding: None,
    authentication: Authentication::Absent,
    world: World::Real,
};

fn stored(mode: Mode, encoding: Encoding) -> Option<Header> {
    Some(Header {
        format: FORMAT,
        mode,
        encoding: Some(encoding),
    })
}

fn build(header: Option<Header>, wishes: Wishes) -> (Result<Foundation, Fault>, Vec<Step>) {
    let ground = Ground {
        header,
        wishes,
        steps: RefCell::default(),
    };
    (lay(&ground), ground.steps.take())
}

fn chosen(wishes: Wishes) -> Encoding {
    let (outcome, steps) = build(None, wishes);
    assert_eq!(outcome, Ok(Foundation::New));
    let mode = wishes.mode.unwrap();
    match steps[..] {
        [
            Step::Announced(announced),
            Step::Adopted(adopted, encoding),
            Step::Begun,
        ] => {
            assert_eq!((announced, adopted), (mode, mode));
            encoding
        }
        _ => panic!("{steps:?}"),
    }
}

#[test]
fn a_new_tree_takes_the_encoding_its_mode_asks_for() {
    let sealed = Wishes {
        mode: Some(Mode::ClusterAware),
        ..PLAIN
    };
    let authenticated = Wishes {
        authentication: Authentication::Present,
        ..sealed
    };
    assert_eq!(chosen(PLAIN), Encoding::Checksum);
    assert_eq!(chosen(sealed), Encoding::Aes);
    assert_eq!(chosen(authenticated), Encoding::AuthenticatedAes);
    assert_eq!(
        chosen(Wishes {
            world: ODD,
            ..PLAIN
        }),
        Encoding::Checksum
    );
    assert_eq!(
        chosen(Wishes {
            world: EVEN,
            ..PLAIN
        }),
        Encoding::Xor
    );
    let sealed_simulation = Wishes {
        world: EVEN,
        ..sealed
    };
    assert_eq!(chosen(sealed_simulation), Encoding::Aes);
}

#[test]
fn a_masked_tree_is_only_accepted_in_simulation() {
    let masked = Wishes {
        encoding: Some(Encoding::Xor),
        ..PLAIN
    };
    assert_eq!(
        chosen(Wishes {
            world: ODD,
            ..masked
        }),
        Encoding::Xor
    );
    let objection = Objection::Unfit {
        required: Encoding::Checksum,
        actual: Encoding::Xor,
    };
    let (outcome, steps) = build(None, masked);
    assert_eq!(
        outcome,
        Err(Fault::genuine(ErrorCode::ENCRYPT_MODE_MISMATCH))
    );
    assert_eq!(
        steps,
        [Step::Announced(Mode::Disabled), Step::Reported(objection)]
    );
}

#[test]
fn a_new_tree_needs_to_know_its_mode() {
    let unknown = |world| {
        build(
            None,
            Wishes {
                mode: None,
                world,
                ..PLAIN
            },
        )
    };
    let failure = |origin| {
        let code = ErrorCode::STORAGE_ENGINE_NOT_INITIALIZED;
        (Err(Fault { code, origin }), Vec::new())
    };
    assert_eq!(unknown(World::Real), failure(Origin::Genuine));
    assert_eq!(unknown(ODD), failure(Origin::Injected));
}

#[test]
fn a_stored_tree_keeps_its_mode_and_encoding() {
    let open = Wishes {
        mode: None,
        ..PLAIN
    };
    let (outcome, steps) = build(stored(Mode::DomainAware, Encoding::Aes), open);
    assert_eq!(outcome, Ok(Foundation::Existing));
    assert_eq!(
        steps,
        [
            Step::Announced(Mode::DomainAware),
            Step::Adopted(Mode::DomainAware, Encoding::Aes),
            Step::Resumed,
        ]
    );
}

#[test]
fn a_stored_tree_is_refused_when_it_is_not_the_wanted_one() {
    let refused = |header, wishes| {
        let (outcome, steps) = build(header, wishes);
        (outcome.unwrap_err().code, steps)
    };
    let old = stored(Mode::Disabled, Encoding::Checksum).map(|header| Header {
        format: FORMAT - 1,
        ..header
    });
    assert_eq!(
        refused(old, PLAIN),
        (
            ErrorCode::UNSUPPORTED_FORMAT_VERSION,
            vec![Step::Reported(Objection::UnknownFormat)]
        )
    );
    assert_eq!(
        refused(stored(Mode::ClusterAware, Encoding::Aes), PLAIN),
        (
            ErrorCode::ENCRYPT_MODE_MISMATCH,
            vec![Step::Reported(Objection::OtherMode)]
        )
    );
    let wanted = Wishes {
        encoding: Some(Encoding::Checksum),
        ..PLAIN
    };
    assert_eq!(
        refused(stored(Mode::Disabled, Encoding::Xor), wanted),
        (
            ErrorCode::UNEXPECTED_ENCODING_TYPE,
            vec![
                Step::Announced(Mode::Disabled),
                Step::Reported(Objection::OtherEncoding)
            ]
        )
    );
}
