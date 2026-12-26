use crate::tool::{
    console::Terminal,
    manual::Manual,
    program::{Action, Program},
    settings::{Audience, Reader, Settings, Stop},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exit {
    Success,
    Failure,
    Exception,
}

impl Exit {
    pub fn code(self) -> i32 {
        match self {
            Self::Success => 0,
            Self::Failure => 1,
            Self::Exception => 11,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Errand {
    pub name: String,
    pub word: String,
    pub program: Program,
    pub action: Action,
    pub settings: Settings,
}

pub struct Front<'a, T: Terminal> {
    pub terminal: &'a T,
    pub manual: &'a Manual,
    pub versions_per_second: i64,
}

impl<T: Terminal> Front<'_, T> {
    pub fn receive(&self, name: &str, words: &[String]) -> Result<Errand, Exit> {
        match (Program::at(name), words.first()) {
            (None, _) => {
                self.terminal.complain(&self.manual.release.title());
                self.terminal.complain(&format!(
                    "ERROR: Unable to determine program type based on executable `{name}'\n"
                ));
                Err(Exit::Failure)
            }
            (Some(program), None) => {
                self.explain(program, Audience::Everyone);
                Err(Exit::Failure)
            }
            (Some(program), Some(first)) => {
                let action = program.action(first);
                let reader = Reader {
                    terminal: self.terminal,
                    name,
                    versions_per_second: self.versions_per_second,
                };
                let settings = reader.read(action, words.iter().cloned());
                let settings = settings.map_err(|stop| self.stop(program, stop))?;
                Ok(Errand {
                    name: name.into(),
                    word: first.clone(),
                    program,
                    action,
                    settings,
                })
            }
        }
    }

    fn explain(&self, program: Program, audience: Audience) {
        self.terminal.say(&self.manual.usage(program, audience));
    }

    fn stop(&self, program: Program, stop: Stop) -> Exit {
        match stop {
            Stop::Refused => Exit::Failure,
            Stop::Help(audience) => {
                self.explain(program, audience);
                Exit::Success
            }
            Stop::Version => {
                self.terminal.say(&self.manual.release.details());
                Exit::Success
            }
            Stop::BuildFlags => {
                self.terminal.say(&self.manual.release.build);
                Exit::Success
            }
        }
    }
}
