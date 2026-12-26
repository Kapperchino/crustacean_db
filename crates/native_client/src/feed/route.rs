use crustacean_core::{error::ErrorCode, version::Version};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedTrouble {
    Popped,
    Cancelled,
    Moved,
    Crowded,
    Finished,
    Fatal,
}

impl From<ErrorCode> for FeedTrouble {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::CHANGE_FEED_POPPED => Self::Popped,
            ErrorCode::OPERATION_CANCELLED => Self::Cancelled,
            ErrorCode::WRONG_SHARD_SERVER
            | ErrorCode::ALL_ALTERNATIVES_FAILED
            | ErrorCode::CONNECTION_FAILED
            | ErrorCode::UNKNOWN_CHANGE_FEED
            | ErrorCode::BROKEN_PROMISE
            | ErrorCode::FUTURE_VERSION
            | ErrorCode::REQUEST_MAYBE_DELIVERED => Self::Moved,
            ErrorCode::STORAGE_TOO_MANY_FEED_STREAMS => Self::Crowded,
            ErrorCode::END_OF_STREAM => Self::Finished,
            _ => Self::Fatal,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Headway {
    Stuck,
    Moving,
}

impl Headway {
    pub fn between(before: Version, now: Version) -> Self {
        match before == now {
            true => Self::Stuck,
            false => Self::Moving,
        }
    }
}

impl FeedTrouble {
    pub fn pause(&self, headway: Headway, previous: f64, shortest: f64) -> f64 {
        match (self, headway) {
            (Self::Crowded, _) | (_, Headway::Stuck) => (previous * 5.0).clamp(0.1, 2.0),
            (_, Headway::Moving) => shortest,
        }
    }
}

pub fn falls_back_to_transaction(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::UNKNOWN_CHANGE_FEED
            | ErrorCode::WRONG_SHARD_SERVER
            | ErrorCode::ALL_ALTERNATIVES_FAILED
            | ErrorCode::BROKEN_PROMISE
            | ErrorCode::SERVER_OVERLOADED
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Member(pub [u64; 2]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub first: usize,
    pub last: usize,
}

pub fn stretches<'a>(teams: impl IntoIterator<Item = &'a [Member]>) -> Vec<Stretch> {
    let mut stretches: Vec<Stretch> = Vec::new();
    let mut previous = None;
    for (index, team) in teams.into_iter().enumerate() {
        let team = team.iter().fold([0; 2], |team, member| {
            [team[0] ^ member.0[0], team[1] ^ member.0[1]]
        });
        match stretches.last_mut().filter(|_| previous == Some(team)) {
            Some(stretch) => stretch.last = index,
            None => stretches.push(Stretch {
                first: index,
                last: index,
            }),
        }
        previous = Some(team);
    }
    stretches
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplyBuffer {
    pub bytes: i32,
    pub smallest: i32,
}

impl ReplyBuffer {
    pub fn share(&self, streams: usize) -> i32 {
        let share = (self.bytes as i64 as u64 / streams as u64) as i32;
        match self.bytes {
            -1 => share,
            _ => share.max(self.smallest),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Follower {
    pub created: f64,
    pub version: Version,
}

pub fn lowest_version(
    followers: impl IntoIterator<Item = Follower>,
    now: f64,
    grace: f64,
) -> Version {
    followers
        .into_iter()
        .filter(|follower| now - follower.created > grace)
        .map(|follower| follower.version)
        .min()
        .unwrap_or(Version::LAST)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbours_with_one_team_form_a_stretch() {
        let [a, b] = [Member([1, 2]), Member([4, 8])];
        let teams: [&[Member]; 4] = [&[a, b], &[b, a], &[a], &[a, b]];
        let stretch = |first, last| Stretch { first, last };
        assert_eq!(
            stretches(teams),
            [stretch(0, 1), stretch(2, 2), stretch(3, 3)]
        );
    }

    #[test]
    fn a_stuck_reader_waits_longer() {
        let moved = FeedTrouble::from(ErrorCode::WRONG_SHARD_SERVER);
        assert_eq!(moved.pause(Headway::Stuck, 0.01, 0.01), 0.1);
        assert_eq!(moved.pause(Headway::Stuck, 0.1, 0.01), 0.5);
        assert_eq!(moved.pause(Headway::Stuck, 1.0, 0.01), 2.0);
        assert_eq!(moved.pause(Headway::Moving, 1.0, 0.01), 0.01);
        assert_eq!(FeedTrouble::Crowded.pause(Headway::Moving, 0.1, 0.01), 0.5);
    }

    #[test]
    fn every_stream_gets_a_usable_buffer() {
        let buffer = ReplyBuffer {
            bytes: 1000,
            smallest: 400,
        };
        assert_eq!(buffer.share(2), 500);
        assert_eq!(buffer.share(4), 400);
    }

    #[test]
    fn young_followers_do_not_hold_the_version_back() {
        let follower = |created, version| Follower {
            created,
            version: Version(version),
        };
        let followers = [follower(1.0, 50), follower(9.5, 10)];
        assert_eq!(lowest_version(followers, 10.0, 5.0), Version(50));
        assert_eq!(lowest_version([], 10.0, 5.0), Version::LAST);
    }
}
