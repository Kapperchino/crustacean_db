use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, future::pending};

use crate::{
    comparison::examine,
    model::{Hold, Model},
    rota::Lap,
    rules::Rules,
    team::{Answer, Appraisal, Delivery, Team},
};

pub struct Terms<T: Team, H: Host> {
    pub team: T,
    pub model: Option<Model<H, T::Twin>>,
    pub rules: Rules,
    pub delivery: Delivery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Done,
    Retry,
}

struct Course<T: Team, H: Host> {
    pending: RefCell<Option<T::Pending>>,
    hold: RefCell<Option<Hold<H, T::Twin>>>,
}

impl<T: Team, H: Host> Default for Course<T, H> {
    fn default() -> Self {
        Self {
            pending: RefCell::default(),
            hold: RefCell::default(),
        }
    }
}

pub struct Errand<T: Team, H: Host> {
    terms: Rc<Terms<T, H>>,
    course: Rc<Course<T, H>>,
    response: Option<Operation<T::Answer>>,
    lap: Lap,
}

impl<T: Team, H: Host> Terms<T, H> {
    fn ask(&self, member: usize, course: &Course<T, H>) -> Operation<T::Answer> {
        let token = self.team.endpoint(member).token.first;
        let hold = self.model.as_ref().map(|model| model.hold(token));
        course.hold.replace(hold);
        let pending = self.team.ask(member);
        let paired = self.model.as_ref().zip(self.twin(token));
        if let Some((model, twin)) = paired {
            let examination = self.team.examine(&twin, &pending, token);
            model.finish_later(examine(examination, self.rules));
        }
        let answer = self.team.answer(&pending);
        course.pending.replace(Some(pending));
        answer
    }

    fn twin(&self, token: u64) -> Option<T::Twin> {
        self.model.as_ref().and_then(|model| model.twin(token))
    }

    fn judge(&self, appraisal: Appraisal, lap: Lap) -> Result<Verdict, Fault> {
        let fault = appraisal.trouble.map(|trouble| trouble.fault());
        let is_overloaded = appraisal.code() == Some(ErrorCode::SERVER_OVERLOADED);
        let is_lost = appraisal.may_have_been_delivered();
        match (fault, self.delivery, lap) {
            (None, _, _) => Ok(Verdict::Done),
            (Some(_), _, _) if is_overloaded => Ok(Verdict::Retry),
            (Some(fault), _, _) if appraisal.is_response() => Err(fault),
            (Some(_), Delivery::AtMostOnce, _) if is_lost => {
                Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED))
            }
            (Some(_), _, Lap::Later) if appraisal.is_behind() => {
                Err(Fault::genuine(ErrorCode::PROCESS_BEHIND))
            }
            (Some(_), _, _) => Ok(Verdict::Retry),
        }
    }
}

impl<T: Team, H: Host> Errand<T, H> {
    pub fn new(terms: &Rc<Terms<T, H>>) -> Self {
        Self {
            terms: terms.clone(),
            course: Rc::default(),
            response: None,
            lap: Lap::First,
        }
    }

    pub fn is_under_way(&self) -> bool {
        self.response.is_some()
    }

    pub fn start(&mut self, member: usize, backoff: f64, lap: Lap) {
        let (terms, course) = (self.terms.clone(), Rc::new(Course::default()));
        self.lap = lap;
        self.course = course.clone();
        self.response = Some(match backoff > 0.0 {
            false => terms.ask(member, &course),
            true => {
                let rest = terms.team.pause(backoff, Priority::DEFAULT_DELAY);
                let asked = async move {
                    rest.await?;
                    terms.ask(member, &course).await
                };
                asked.boxed_local()
            }
        });
    }

    pub async fn heard(&mut self) -> Result<T::Answer, Fault> {
        match &mut self.response {
            Some(response) => response.await,
            None => pending().await,
        }
    }

    pub fn settle(&mut self, answer: &T::Answer) -> Result<Verdict, Fault> {
        let appraisal = answer.appraisal();
        self.response = None;
        self.course.pending.take();
        if let Some(hold) = self.course.hold.take() {
            hold.release(appraisal);
        }
        self.terms.judge(appraisal, self.lap)
    }
}

impl<T: Team, H: Host> Drop for Errand<T, H> {
    fn drop(&mut self) {
        let unfinished = self.course.pending.take().zip(self.course.hold.take());
        if let Some((pending, hold)) = unfinished {
            let model = hold.model().clone();
            let answer = self.terms.team.answer(&pending);
            model.make_room();
            model.finish_later(async move {
                let answer = answer.await?;
                hold.release(answer.appraisal());
                Ok(())
            });
        }
    }
}
