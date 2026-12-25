use std::{cell::RefCell, collections::VecDeque, future::poll_fn, task::Poll, task::Waker};

struct Mailbox<T> {
    letters: VecDeque<T>,
    reader: Option<Waker>,
}

pub struct Channel<T>(RefCell<Mailbox<T>>);

impl<T> Default for Channel<T> {
    fn default() -> Self {
        Self(RefCell::new(Mailbox {
            letters: VecDeque::new(),
            reader: None,
        }))
    }
}

impl<T> Channel<T> {
    pub fn send(&self, letter: T) {
        let reader = {
            let mut mailbox = self.0.borrow_mut();
            mailbox.letters.push_back(letter);
            mailbox.reader.take()
        };
        reader.into_iter().for_each(Waker::wake);
    }

    pub async fn receive(&self) -> T {
        poll_fn(|context| {
            let mut mailbox = self.0.borrow_mut();
            match mailbox.letters.pop_front() {
                Some(letter) => Poll::Ready(letter),
                None => {
                    mailbox.reader = Some(context.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}
