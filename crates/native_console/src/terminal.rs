use std::{
    io::{self, BufRead, IsTerminal, Write},
    thread,
};

use bytes::Bytes;
use crustacean_reactor::{offload::Offload, reactor::Reactor};
use crustacean_runtime::{host::Operation, priority::Priority, trigger::Trigger};
use futures::FutureExt;
use signal_hook::{consts::SIGINT, iterator::Signals};

const LINE_END: u8 = b'\n';

thread_local! {
    static INTERRUPTS: Trigger = Trigger::default();
}

#[derive(Clone)]
pub struct Terminal {
    input: Offload,
}

fn next_line() -> Option<Vec<u8>> {
    let mut line = Vec::new();
    let read = io::stdin().lock().read_until(LINE_END, &mut line);
    let is_there = read.is_ok_and(|length| length > 0);
    if line.last() == Some(&LINE_END) {
        line.pop();
    }
    is_there.then_some(line)
}

impl Terminal {
    pub fn open(reactor: &Reactor) -> io::Result<Self> {
        let bell = reactor.bell();
        let mut signals = Signals::new([SIGINT])?;
        thread::Builder::new()
            .name("fdb-signals".to_owned())
            .spawn(move || {
                signals.forever().for_each(|_| {
                    let errand = Box::new(|| INTERRUPTS.with(Trigger::fire));
                    bell.ring(Priority::DEFAULT_DELAY, errand)
                        .unwrap_or_default();
                });
            })?;
        Ok(Self {
            input: Offload::with_threads(1, reactor.bell())?,
        })
    }

    pub fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>> {
        if io::stdin().is_terminal() {
            print!("{prompt}");
        }
        self.flush();
        let line = self.input.run(Priority::DEFAULT_DELAY, next_line);
        async move { line.await.map(|line| line.map(Bytes::from)) }.boxed_local()
    }

    pub fn interrupted(&self) -> Operation<()> {
        INTERRUPTS.with(Trigger::next).boxed_local()
    }

    pub fn say(&self, text: &[u8]) {
        io::stdout().write_all(text).unwrap_or_default();
    }

    pub fn complain(&self, text: &[u8]) {
        io::stderr().write_all(text).unwrap_or_default();
    }

    pub fn flush(&self) {
        io::stdout().flush().unwrap_or_default();
    }
}
