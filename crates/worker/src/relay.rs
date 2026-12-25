use std::{iter::once, ops::Range};

use crustacean_core::address::Contact;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::uid::Uid;
use futures::future::try_join_all;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub contact: Contact,
    pub token: Uid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Share {
    recipient: usize,
    followers: Range<usize>,
}

impl Share {
    fn divided(recipients: usize, amount: usize) -> Vec<Self> {
        (1..=amount)
            .scan(0, |recipient, part| {
                let share = Self {
                    recipient: *recipient,
                    followers: *recipient + 1..(recipients * part / amount).max(*recipient + 1),
                };
                *recipient = share.followers.end;
                Some(share)
            })
            .take_while(|share| share.recipient < recipients)
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Missed(Vec<Endpoint>),
    Unreachable,
}

pub trait Post {
    fn forward(&self, recipient: &Endpoint, followers: &[Endpoint]) -> Operation<Answer>;
}

pub struct Relay<P> {
    pub post: P,
    pub recipients: Vec<Endpoint>,
    pub behind: Option<Endpoint>,
    pub amount: usize,
}

impl<P: Post> Relay<P> {
    pub async fn run(self) -> Result<Vec<Endpoint>, Fault> {
        let shares = Share::divided(self.recipients.len(), self.amount);
        let answers = shares.iter().map(|share| {
            let recipient = &self.recipients[share.recipient];
            let followers = &self.recipients[share.followers.clone()];
            self.post.forward(recipient, followers)
        });
        let mut answers: Vec<_> = answers.collect();
        answers.reverse();
        let answers = try_join_all(answers).await?;
        let missed = shares
            .iter()
            .zip(answers.into_iter().rev())
            .flat_map(|(share, answer)| match answer {
                Answer::Missed(missed) => missed,
                Answer::Unreachable => self.recipients[share.followers.clone()]
                    .iter()
                    .chain(once(&self.recipients[share.recipient]))
                    .copied()
                    .collect(),
            });
        Ok(self.behind.into_iter().chain(missed).collect())
    }
}
