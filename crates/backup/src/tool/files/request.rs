use std::fmt::{Display, Formatter};

use crustacean_core::version::Version;
use crustacean_options::{Found, Matching, Options, Strangers};

use crate::{
    container::{
        describing::{NONE, describe},
        shelf::Shelf,
        telling::{Calendar, Tale, Times},
    },
    file::depot::Depth,
    tool::{
        choices::{Choice, file_spellings},
        console::Console,
        settings::Settings,
    },
};
use crustacean_runtime::fault::Fault;

pub const FIRST: Version = Version(0);

pub fn options(words: Vec<String>) -> Options<Choice> {
    Options::new(file_spellings(), Matching::Exact, Strangers::Refused, words)
}

pub fn complain_of(console: &impl Console, found: &Found<Choice>) {
    let text = &found.text;
    console.complain(&format!("ERROR: argument given for option: {text}\n"));
}

pub fn accepts_format(console: &impl Console, format: &str) -> bool {
    let is_known = ["xml", "json"].contains(&format.to_ascii_lowercase().as_str());
    if !is_known {
        console.complain(&format!("ERROR: Unrecognized trace format {format}\n"));
    }
    is_known
}

pub struct Traces<'a>(pub &'a Settings);

impl Display for Traces<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let named = [
            ("LogDir", Choice::TraceDirectory),
            ("Format", Choice::TraceFormat),
            ("LogGroup", Choice::TraceGroup),
        ];
        named
            .into_iter()
            .filter(|_| self.0.has(Choice::Trace))
            .filter_map(|(name, choice)| self.0.text(choice).map(|text| (name, text)))
            .filter(|(_, text)| !text.is_empty())
            .try_for_each(|(name, text)| write!(formatter, " {name}:{text}"))
    }
}

pub async fn tell_contents<S: Shelf>(
    shelf: &S,
    console: &impl Console,
    calendar: &impl Calendar,
) -> Result<(), Fault> {
    let description = describe(shelf, Depth::Surface, NONE).await?;
    let tale = Tale {
        description: &description,
        detail: "",
        times: &Times::default(),
        calendar,
    };
    console.say(&format!("\n{}\n", tale.text()));
    Ok(())
}
