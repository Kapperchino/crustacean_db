use std::rc::Rc;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, priority::Priority};
use crustacean_transport::station::Availability;
use futures::{FutureExt, future::select_all};

use crate::{
    rota::{Pair, Rota},
    rules::Rules,
    shares::Shares,
    team::{Answer, Delivery, Panel, Trouble},
};

pub async fn anyone_returns(panel: &impl Panel) -> Result<(), Fault> {
    let returns = (0..panel.len()).map(|member| panel.becomes_available(member));
    select_all(returns).map(|(returned, _, _)| returned).await
}

struct Patience {
    attempts: usize,
    backoff: f64,
}

async fn ask<P: Panel>(
    panel: &P,
    member: usize,
    shares: &Shares,
    delivery: Delivery,
) -> Result<Option<P::Answer>, Fault> {
    let pending = panel.ask(member);
    let answer = panel.answer(&pending).await?;
    let appraisal = answer.appraisal();
    match (appraisal.trouble, delivery) {
        (None | Some(Trouble::Refused(_)), _) => {
            if let Some(load) = answer.load() {
                shares.note(member, load, panel.now());
            }
            Ok(Some(answer))
        }
        (Some(Trouble::Lost(fault)), _) if !appraisal.may_have_been_delivered() => Err(fault),
        (Some(Trouble::Lost(_)), Delivery::AtMostOnce) => {
            Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED))
        }
        (Some(Trouble::Lost(_)), Delivery::AtLeastOnce) => Ok(None),
    }
}

pub async fn ask_any<P: Panel>(
    panel: P,
    shares: Rc<Shares>,
    rules: Rules,
    delivery: Delivery,
) -> Result<P::Answer, Fault> {
    let size = panel.len();
    let best = shares.draw(&panel);
    let mut rota = Rota::new(size, Pair::drawn(&panel, best, size));
    let mut patience = Patience {
        attempts: 0,
        backoff: 0.0,
    };
    let mut answer = None;
    while answer.is_none() {
        let is_available = |member| panel.availability(member) == Availability::Available;
        match rota.find(is_available) {
            None => {
                anyone_returns(&panel).await?;
                patience.attempts = 0;
            }
            Some(member) => {
                if patience.backoff > 0.0 {
                    let rest = panel.pause(patience.backoff, Priority::DEFAULT_DELAY);
                    rest.await?;
                }
                answer = ask(&panel, member, &shares, delivery).await?;
                patience.attempts += 1;
                if patience.attempts >= size {
                    patience.backoff = rules.next_backoff(patience.backoff);
                }
            }
        }
        if answer.is_none() {
            rota.advance();
            panel.renew();
        }
    }
    answer.ok_or(Fault::INTERNAL)
}
