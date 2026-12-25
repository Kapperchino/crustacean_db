use std::ops::Range;

use crustacean_runtime::{fault::Fault, host::Operation};
use futures::future::try_join_all;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Relay {
    pub to: usize,
    pub onwards: Range<usize>,
}

pub fn relays(listeners: usize, fanout: usize) -> impl Iterator<Item = Relay> {
    (1..=fanout)
        .scan(0, move |next, turn| {
            let to = *next;
            *next = (to + 1).max(listeners * turn / fanout);
            Some(Relay {
                to,
                onwards: to + 1..*next,
            })
        })
        .take_while(move |relay| relay.to < listeners)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    Omitted,
    Expected,
}

pub trait Broadcast: 'static {
    fn listeners(&self) -> usize;
    fn send(&self, relay: Relay) -> Operation<()>;
    fn acknowledge(&self);
}

pub async fn broadcast(
    message: impl Broadcast,
    fanout: usize,
    receipt: Receipt,
) -> Result<(), Fault> {
    let sent: Vec<_> = relays(message.listeners(), fanout)
        .map(|relay| message.send(relay))
        .collect();
    try_join_all(sent).await?;
    match receipt {
        Receipt::Omitted => {}
        Receipt::Expected => message.acknowledge(),
    }
    Ok(())
}
