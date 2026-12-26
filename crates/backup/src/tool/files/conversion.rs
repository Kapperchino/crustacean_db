use std::fmt::{Display, Formatter};

use crustacean_core::version::Version;
use crustacean_options::{Found, amount::Scanned};

use crate::tool::{
    choices::Choice,
    console::Console,
    files::request::{Traces, accepts_format, complain_of, options},
    front::Exit,
    settings::Settings,
};

const USAGE: &str = include_str!("../manual/fdbconvert.txt");
const UNSET: Version = Version(-1);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Conversion {
    pub settings: Settings,
    pub begin: Version,
    pub end: Version,
}

impl Default for Conversion {
    fn default() -> Self {
        Self {
            settings: Settings::default(),
            begin: UNSET,
            end: UNSET,
        }
    }
}

impl Display for Conversion {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "ContainerURL:{} Begin:{} End:{}{}",
            self.container(),
            self.begin.0,
            self.end.0,
            Traces(&self.settings)
        )
    }
}

impl Conversion {
    pub fn receive(console: &impl Console, build: &str, words: Vec<String>) -> Result<Self, Exit> {
        let read = options(words).try_fold(Self::default(), |conversion, found| {
            conversion.given(console, build, found)
        });
        let shown = match &read {
            Ok(conversion) => conversion,
            Err(conversion) => conversion,
        };
        console.say(&format!("Params: {shown}\n"));
        let accepted = match read {
            Ok(conversion) if conversion.is_complete() => Ok(conversion),
            Ok(_) => Err(Exit::Success),
            Err(_) => Err(Exit::Failure),
        };
        accepted.inspect_err(|_| console.say(USAGE))
    }

    pub fn container(&self) -> &str {
        self.settings.text(Choice::Container).unwrap_or_default()
    }

    fn is_complete(&self) -> bool {
        self.begin != UNSET && self.end != UNSET && !self.container().is_empty()
    }

    fn given(
        self,
        console: &impl Console,
        build: &str,
        found: Found<Choice>,
    ) -> Result<Self, Box<Self>> {
        match (&found.given, found.choice) {
            (Err(_), _) => {
                complain_of(console, &found);
                Err(self.into())
            }
            (Ok(None), Some(Choice::Help)) => {
                console.say(USAGE);
                Err(self.into())
            }
            (Ok(None), Some(Choice::BuildFlags)) => {
                console.say(build);
                Err(self.into())
            }
            (Ok(None), Some(Choice::Trace)) => {
                Ok(self.with(|settings| settings.with_flag(Choice::Trace)))
            }
            (Ok(Some(value)), Some(choice)) => self.valued(console, choice, value),
            (Ok(_), _) => Ok(self),
        }
    }

    fn with(self, change: impl FnOnce(Settings) -> Settings) -> Self {
        Self {
            settings: change(self.settings),
            ..self
        }
    }

    fn valued(
        self,
        console: &impl Console,
        choice: Choice,
        value: &str,
    ) -> Result<Self, Box<Self>> {
        let version = |which: &str, Version(unset): Version| {
            let version = Scanned::wide(value).or_blank(unset).map(Version);
            if version.is_none() {
                let line = format!("ERROR: could not parse {which} version {value}\n");
                console.complain(&line);
                console.say(USAGE);
            }
            version
        };
        match choice {
            Choice::BeginVersion => match version("begin", self.begin) {
                Some(begin) => Ok(Self { begin, ..self }),
                None => Err(self.into()),
            },
            Choice::EndVersion => match version("end", self.end) {
                Some(end) => Ok(Self { end, ..self }),
                None => Err(self.into()),
            },
            Choice::TraceFormat if !accepts_format(console, value) => Err(self.into()),
            Choice::Container
            | Choice::TraceDirectory
            | Choice::TraceFormat
            | Choice::TraceGroup => {
                Ok(self.with(|settings| settings.with_text(choice, value.into())))
            }
            _ => Ok(self),
        }
    }
}
