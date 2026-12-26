use std::collections::BTreeMap;

const UNKNOWN: &[u8] = b"Unknown";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientVersion<'a> {
    pub client: &'a [u8],
    pub source: &'a [u8],
    pub protocol: &'a [u8],
}

impl ClientVersion<'static> {
    pub const UNKNOWN: Self = Self {
        client: UNKNOWN,
        source: UNKNOWN,
        protocol: UNKNOWN,
    };
}

#[derive(Clone, Copy, Debug)]
pub struct Client<'a> {
    pub issues: &'a [&'a [u8]],
    pub versions: &'a [ClientVersion<'a>],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Topic<'a> {
    Issue(&'a [u8]),
    Supported(ClientVersion<'a>),
    NewestProtocol(&'a [u8]),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Samples {
    pub count: i32,
    pub members: Vec<usize>,
}

impl Samples {
    fn add(&mut self, member: usize, most: usize) {
        self.count += 1;
        if self.members.len() < most && self.members.last() != Some(&member) {
            self.members.push(member);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Census<'a> {
    pub clients: i32,
    pub topics: BTreeMap<Topic<'a>, Samples>,
}

impl<'a> Client<'a> {
    fn topics(&self) -> impl Iterator<Item = Topic<'a>> + use<'a> {
        let newest = self.versions.iter().map(|version| version.protocol).max();
        let unknown = match newest {
            Some(_) => None,
            None => Some(Topic::Supported(ClientVersion::UNKNOWN)),
        };
        let issues = self.issues.iter().copied().map(Topic::Issue);
        let versions = self.versions.iter().copied().map(Topic::Supported);
        issues
            .chain(unknown)
            .chain(versions)
            .chain(newest.map(Topic::NewestProtocol))
    }
}

impl<'a> Census<'a> {
    pub fn of(clients: impl IntoIterator<Item = Client<'a>>, most: usize) -> Self {
        clients
            .into_iter()
            .enumerate()
            .fold(Self::default(), |mut census, (place, client)| {
                census.clients += i32::from(!client.versions.is_empty());
                client.topics().for_each(|topic| {
                    census.topics.entry(topic).or_default().add(place, most);
                });
                census
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(protocol: &'static [u8]) -> ClientVersion<'static> {
        ClientVersion {
            client: b"7.3",
            source: b"s",
            protocol,
        }
    }

    #[test]
    fn clients_are_counted_by_topic_and_sampled_up_to_a_limit() {
        let versions = [version(b"2"), version(b"3")];
        let modern = Client {
            issues: &[b"slow", b"slow"],
            versions: &versions,
        };
        let silent = Client {
            issues: &[b"slow"],
            versions: &[],
        };
        let census = Census::of([modern, silent, modern, modern], 2);
        let samples = |count, members: &[usize]| Samples {
            count,
            members: members.to_vec(),
        };
        assert_eq!(census.clients, 3);
        assert_eq!(census.topics[&Topic::Issue(b"slow")], samples(7, &[0, 1]));
        assert_eq!(
            census.topics[&Topic::Supported(ClientVersion::UNKNOWN)],
            samples(1, &[1])
        );
        assert_eq!(
            census.topics[&Topic::NewestProtocol(b"3")],
            samples(3, &[0, 2])
        );
        assert_eq!(census.topics.len(), 5);
    }
}
