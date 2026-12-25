use std::{cell::RefCell, rc::Rc};

use crustacean_core::address::{Address, Contact, Ip, Origin};
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise};
use crustacean_wire::uid::Uid;
use crustacean_worker::relay::{Answer, Endpoint, Post, Relay};
use futures::{
    FutureExt,
    future::{pending, ready},
};

fn endpoint(id: u64) -> Endpoint {
    Endpoint {
        contact: Contact {
            primary: Address {
                flags: 0,
                ip: Ip::Four(1),
                port: id as u16,
                origin: Origin::Literal,
            },
            secondary: None,
        },
        token: Uid {
            first: id,
            second: 0,
        },
    }
}

fn endpoints(ids: impl IntoIterator<Item = u64>) -> Vec<Endpoint> {
    ids.into_iter().map(endpoint).collect()
}

type Letters = Rc<RefCell<Vec<(u64, Vec<u64>)>>>;

struct Office {
    letters: Letters,
    answer: fn(u64) -> Answer,
}

impl Post for Office {
    fn forward(&self, recipient: &Endpoint, followers: &[Endpoint]) -> Operation<Answer> {
        let followers = followers.iter().map(|follower| follower.token.first);
        let recipient = recipient.token.first;
        self.letters
            .borrow_mut()
            .push((recipient, followers.collect()));
        ready(Ok((self.answer)(recipient))).boxed_local()
    }
}

struct Sent {
    letters: Vec<(u64, Vec<u64>)>,
    missed: Vec<u64>,
}

fn sent(recipients: u64, amount: usize, answer: fn(u64) -> Answer, behind: Option<u64>) -> Sent {
    let letters = Letters::default();
    let relay = Relay {
        post: Office {
            letters: letters.clone(),
            answer,
        },
        recipients: endpoints(0..recipients),
        behind: behind.map(endpoint),
        amount,
    };
    let missed = relay.run().now_or_never().unwrap().unwrap();
    Sent {
        letters: letters.take(),
        missed: missed.iter().map(|missed| missed.token.first).collect(),
    }
}

fn nobody(_: u64) -> Answer {
    Answer::Missed(Vec::new())
}

fn upstream_letters(recipients: usize, amount: usize) -> Vec<(u64, Vec<u64>)> {
    let mut current = 0;
    let mut letters = Vec::new();
    (0..amount).for_each(|part| {
        if current < recipients {
            let recipient = current as u64;
            current += 1;
            let mut followers = Vec::new();
            while current < recipients * (part + 1) / amount {
                followers.push(current as u64);
                current += 1;
            }
            letters.push((recipient, followers));
        }
    });
    letters
}

#[test]
fn recipients_are_divided_like_upstream() {
    assert_eq!(
        sent(7, 2, nobody, None).letters,
        [(0, vec![1, 2]), (3, vec![4, 5, 6])]
    );
    (0..40).for_each(|recipients| {
        (1..8).for_each(|amount| {
            assert_eq!(
                sent(recipients as u64, amount, nobody, None).letters,
                upstream_letters(recipients, amount),
                "{recipients} {amount}"
            );
        });
    });
}

#[test]
fn an_unreachable_recipient_is_missed_after_its_followers() {
    let sent = sent(
        7,
        2,
        |recipient| match recipient {
            0 => Answer::Unreachable,
            _ => Answer::Missed(endpoints([6])),
        },
        Some(99),
    );
    assert_eq!(sent.missed, [99, 1, 2, 0, 6]);
}

#[test]
fn a_relay_without_recipients_reports_only_itself() {
    assert_eq!(sent(0, 2, nobody, None).missed, Vec::<u64>::new());
    assert_eq!(sent(0, 2, nobody, Some(5)).missed, [5]);
}

struct Slow(RefCell<Vec<Operation<Answer>>>);

impl Post for Slow {
    fn forward(&self, _: &Endpoint, _: &[Endpoint]) -> Operation<Answer> {
        self.0.borrow_mut().remove(0)
    }
}

#[test]
fn a_relay_waits_for_every_answer_and_keeps_their_order() {
    let answers: [Promise<Answer>; 2] = Default::default();
    let promised = answers.iter().map(|answer| answer.promised().boxed_local());
    let mut relay = Relay {
        post: Slow(RefCell::new(promised.collect())),
        recipients: endpoints(0..2),
        behind: None,
        amount: 2,
    }
    .run()
    .boxed_local();
    assert!(relay.as_mut().now_or_never().is_none());
    let [first, second] = answers;
    second.settle(Ok(Answer::Missed(endpoints([8]))));
    assert!(relay.as_mut().now_or_never().is_none());
    first.settle(Ok(Answer::Missed(endpoints([9]))));
    assert_eq!(relay.now_or_never(), Some(Ok(endpoints([9, 8]))));
}

#[test]
fn a_fault_in_one_answer_ends_the_relay() {
    let failed = ready(Err(Fault::INTERNAL)).boxed_local();
    let relay = Relay {
        post: Slow(RefCell::new(vec![failed])),
        recipients: endpoints(0..1),
        behind: None,
        amount: 2,
    };
    assert_eq!(relay.run().now_or_never(), Some(Err(Fault::INTERNAL)));
}

struct Envelope {
    recipient: u64,
    returned: Rc<RefCell<Vec<u64>>>,
}

impl Drop for Envelope {
    fn drop(&mut self) {
        self.returned.borrow_mut().push(self.recipient);
    }
}

struct Silence(Rc<RefCell<Vec<u64>>>);

impl Post for Silence {
    fn forward(&self, recipient: &Endpoint, _: &[Endpoint]) -> Operation<Answer> {
        let envelope = Envelope {
            recipient: recipient.token.first,
            returned: self.0.clone(),
        };
        async move {
            let _envelope = envelope;
            pending().await
        }
        .boxed_local()
    }
}

#[test]
fn an_abandoned_relay_withdraws_its_last_letter_first() {
    let returned = Rc::new(RefCell::new(Vec::new()));
    let relay = Relay {
        post: Silence(returned.clone()),
        recipients: endpoints(1..=3),
        behind: None,
        amount: 3,
    };
    assert!(relay.run().now_or_never().is_none());
    assert_eq!(*returned.borrow(), [3, 2, 1]);
}
