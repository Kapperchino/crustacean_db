mod bench;

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use bench::Bench;
use crustacean_cluster_controller::broadcast::{Audience, Newsroom, Press, Readership};
use crustacean_runtime::host::{Operation, Setting};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Address(Audience),
    Resubscribe(Readership),
    Remind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum News {
    Silence,
    Revision,
    Subscription,
}

struct Desk {
    news: VecDeque<News>,
    sent: VecDeque<Option<usize>>,
    deeds: Vec<Deed>,
}

#[derive(Clone)]
struct Gazette {
    host: Bench,
    desk: Rc<RefCell<Desk>>,
}

impl Gazette {
    fn deeds(naps: usize, news: &[News], sent: &[Option<usize>]) -> Vec<Deed> {
        let gazette = Self {
            host: Bench::seeded(4, Setting::Simulated).resting(naps),
            desk: Rc::new(RefCell::new(Desk {
                news: [News::Silence].iter().chain(news).copied().collect(),
                sent: sent.iter().copied().collect(),
                deeds: Vec::new(),
            })),
        };
        let press = Press {
            newsroom: gazette.clone(),
            gathering: 0.1,
        };
        assert_eq!(press.run().now_or_never(), None);
        gazette.desk.borrow().deeds.clone()
    }

    fn heard(&self, news: News) -> Operation<()> {
        match self.desk.borrow().news.front() == Some(&news) {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }

    fn note(&self, deed: Deed) {
        self.desk.borrow_mut().deeds.push(deed);
    }
}

impl Newsroom for Gazette {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn listen(&self) {
        self.desk.borrow_mut().news.pop_front();
    }

    fn revision(&self) -> Operation<()> {
        self.heard(News::Revision)
    }

    fn subscription(&self) -> Operation<()> {
        self.heard(News::Subscription)
    }

    fn address(&self, audience: Audience) {
        self.note(Deed::Address(audience));
    }

    fn send(&self) -> Operation<usize> {
        match self.desk.borrow_mut().sent.pop_front().flatten() {
            None => pending().boxed_local(),
            Some(missed) => ready(Ok(missed)).boxed_local(),
        }
    }

    fn resubscribe(&self, readership: Readership) {
        self.note(Deed::Resubscribe(readership));
    }

    fn remind(&self) {
        self.desk.borrow_mut().news[0] = News::Subscription;
        self.note(Deed::Remind);
    }
}

#[test]
fn a_revision_reaches_everyone_and_a_subscription_only_the_subscribers() {
    let everyone = Gazette::deeds(0, &[News::Revision, News::Silence], &[Some(0)]);
    assert_eq!(everyone, [Deed::Address(Audience::Everyone)]);
    let subscribers = Gazette::deeds(1, &[News::Subscription, News::Silence], &[Some(0)]);
    assert_eq!(subscribers, [Deed::Address(Audience::Subscribers)]);
}

#[test]
fn missed_readers_are_served_in_the_next_edition() {
    let news = [News::Revision, News::Silence, News::Silence];
    let expected = [
        Deed::Address(Audience::Everyone),
        Deed::Resubscribe(Readership::Missed),
        Deed::Remind,
        Deed::Address(Audience::Subscribers),
    ];
    assert_eq!(Gazette::deeds(1, &news, &[Some(2), Some(0)]), expected);
}

#[test]
fn an_unfinished_edition_is_repeated_for_new_subscribers() {
    let news = [News::Revision, News::Subscription, News::Silence];
    let expected = [
        Deed::Address(Audience::Everyone),
        Deed::Resubscribe(Readership::Whole),
        Deed::Address(Audience::Subscribers),
    ];
    assert_eq!(Gazette::deeds(1, &news, &[None, Some(0)]), expected);
}
