use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_management::ranges::{Boundary, Change, Settings, change, every};
use crustacean_runtime::fault::Fault;

use crate::{
    desk::{Desk, Place, Verdict},
    text::printable,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listing {
    Configured,
    Everything,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Chosen<'a> {
    settings: Settings,
    rest: &'a [Bytes],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unread<'a> {
    Unknown(&'a Bytes),
    Valueless(&'a Bytes),
}

impl Unread<'_> {
    fn complaint(self) -> Vec<u8> {
        match self {
            Self::Unknown(name) => {
                format!("Unknown range option: '{}'", printable(name)).into_bytes()
            }
            Self::Valueless(name) => [
                b"Required argument for range option '",
                &name[..],
                b"' missing or invalid.",
            ]
            .concat(),
        }
    }
}

impl<'a> Chosen<'a> {
    fn next(self, name: &'a Bytes, rest: &'a [Bytes]) -> Result<Self, Unread<'a>> {
        let number = || {
            let word = rest.first().and_then(|word| std::str::from_utf8(word).ok());
            word.and_then(|word| word.parse::<i32>().ok())
                .ok_or(Unread::Valueless(name))
        };
        let settings = self.settings;
        match &name[..] {
            b"replication" => Ok(Self {
                settings: Settings {
                    replication: Some(number()?),
                    ..settings
                },
                rest: &rest[1..],
            }),
            b"teamID" => Ok(Self {
                settings: Settings {
                    team: Some(number()?),
                    ..settings
                },
                rest: &rest[1..],
            }),
            b"default" => Ok(Self {
                settings: Settings::default(),
                rest,
            }),
            _ => Err(Unread::Unknown(name)),
        }
    }
}

fn refuse<D: Desk>(desk: &D, complaint: &[u8]) -> Verdict {
    desk.complain(&[b"ERROR: ", complaint, b"\n"].concat());
    Verdict::Misused
}

fn count(number: usize) -> Json {
    Json::Integer(number as i128)
}

fn document(boundaries: &[Boundary], listing: Listing) -> Json {
    let text = |key: &Bytes| Json::Text(key.to_vec());
    let is_configured = |settings: Settings| settings != Settings::default();
    let ranges = boundaries.iter().zip(boundaries.iter().skip(1));
    let configured = ranges
        .clone()
        .filter(|(first, _)| is_configured(first.settings))
        .count();
    let shown = ranges.clone().filter(|(first, _)| match listing {
        Listing::Everything => true,
        Listing::Configured => is_configured(first.settings),
    });
    let shown = shown.map(|(first, next)| {
        let Settings { replication, team } = first.settings;
        let number = |number: Option<i32>| number.map(|number| Json::Integer(number.into()));
        let settings = Json::object([])
            .with("replicationFactor", number(replication))
            .with("teamID", number(team));
        Json::object([
            ("begin", text(&first.key)),
            ("configuration", settings),
            ("end", text(&next.key)),
        ])
    });
    Json::object([
        ("numBoundaries", count(boundaries.len())),
        ("numConfiguredRanges", count(configured)),
        ("numDefaultRanges", count(ranges.len() - configured)),
        ("ranges", Json::Array(shown.collect())),
    ])
}

async fn show<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let stranger = words.iter().find(|word| *word != "includeDefault");
    match stranger {
        Some(stranger) => {
            let complaint = format!("Unknown argument: '{}'", printable(stranger));
            Ok(refuse(desk, complaint.as_bytes()))
        }
        None => {
            let listing = match words {
                [] => Listing::Configured,
                _ => Listing::Everything,
            };
            let boundaries = every(desk.host(), &desk.begin(Place::Cluster)).await?;
            let shown = document(&boundaries, listing).pretty(Spelling::Bytes);
            desk.say(&[&shown[..], b"\n"].concat());
            Ok(Verdict::Done)
        }
    }
}

async fn apply<D: Desk>(
    desk: &D,
    range: &KeyRange,
    options: &[Bytes],
    manner: fn(Settings) -> Change,
) -> Result<Verdict, Fault> {
    let mut verdict = Verdict::Done;
    let mut chosen = Chosen {
        settings: Settings::default(),
        rest: options,
    };
    while let (Verdict::Done, [name, rest @ ..]) = (verdict, chosen.rest) {
        match chosen.next(name, rest) {
            Ok(next) => {
                let transaction = desk.begin(Place::Cluster);
                change(desk.host(), &transaction, range, manner(next.settings)).await?;
                chosen = next;
            }
            Err(unread) => verdict = refuse(desk, &unread.complaint()),
        }
    }
    Ok(verdict)
}

async fn alter<D: Desk>(
    desk: &D,
    words: &[Bytes],
    manner: fn(Settings) -> Change,
) -> Result<Verdict, Fault> {
    match words {
        [begin, end, _, ..] if end <= begin => {
            Ok(refuse(desk, b"Range end must be > range begin."))
        }
        [begin, end, options @ ..] if !options.is_empty() => {
            let range = KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?;
            apply(desk, &range, options, manner).await
        }
        _ => Ok(refuse(
            desk,
            b"Begin, end, and at least one configuration option are required.",
        )),
    }
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match &words[1..] {
        [] => Ok(refuse(desk, b"No subcommand given.")),
        [action, words @ ..] => match &action[..] {
            b"show" => show(desk, words).await,
            b"update" => alter(desk, words, Change::Update).await,
            b"set" => alter(desk, words, Change::Replace).await,
            action => {
                let complaint = format!("Unknown command: '{}'", printable(action));
                Ok(refuse(desk, complaint.as_bytes()))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(line: &'static str) -> Result<Settings, Vec<u8>> {
        let words: Vec<Bytes> = line.split(' ').map(Bytes::from).collect();
        let chosen = Chosen {
            settings: Settings {
                replication: Some(3),
                team: None,
            },
            rest: &words,
        };
        let next = chosen.next(&words[0], &words[1..]);
        next.map(|next| next.settings).map_err(Unread::complaint)
    }

    #[test]
    fn options_change_what_was_chosen() {
        let both = Settings {
            replication: Some(3),
            team: Some(-7),
        };
        assert_eq!(read("teamID -7"), Ok(both));
        assert_eq!(read("default"), Ok(Settings::default()));
        let valueless = b"Required argument for range option 'replication' missing or invalid.";
        assert_eq!(read("replication"), Err(valueless.to_vec()));
        assert_eq!(read("replication 5x"), Err(valueless.to_vec()));
        assert_eq!(read("x"), Err(b"Unknown range option: 'x'".to_vec()));
    }

    #[test]
    fn default_ranges_are_counted_and_hidden() {
        let boundary = |key, replication| Boundary {
            key: Bytes::from_static(key),
            settings: Settings {
                replication,
                team: None,
            },
        };
        let known = [
            boundary(b"", None),
            boundary(b"a", Some(3)),
            boundary(b"\xff\xff", None),
        ];
        let shown = document(&known, Listing::Configured).to_bytes();
        let wanted = b"{\"numBoundaries\":3,\"numConfiguredRanges\":1,\"numDefaultRanges\":1,\
                       \"ranges\":[{\"begin\":\"a\",\"configuration\":{\"replicationFactor\":3},\
                       \"end\":\"\xff\xff\"}]}";
        assert_eq!(shown, wanted);
    }
}
