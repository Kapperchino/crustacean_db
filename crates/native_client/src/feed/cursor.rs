use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position {
    CatchingUp,
    AtLatest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reply {
    pub batches: usize,
    pub first_mutations: usize,
    pub first: Version,
}

#[derive(Clone, Copy, Debug)]
pub struct Cursor {
    begin: Version,
    end: Version,
    next: Version,
    last_empty: Option<Version>,
    position: Position,
}

impl Cursor {
    pub fn over(begin: Version, end: Version) -> Self {
        Self {
            begin,
            end,
            next: begin,
            last_empty: None,
            position: Position::CatchingUp,
        }
    }

    pub fn next(&self) -> Version {
        self.next
    }

    pub fn is_finished(&self) -> bool {
        self.next >= self.end
    }

    pub fn is_at_latest(&self) -> bool {
        self.position == Position::AtLatest
    }

    pub fn reach_latest(&mut self) {
        self.position = Position::AtLatest;
    }

    pub fn is_greeting(&self, reply: Reply) -> bool {
        self.next == self.begin
            && reply.batches == 1
            && reply.first_mutations == 0
            && reply.first.0 == self.begin.0 - 1
    }

    pub fn takes(&self, version: Version) -> bool {
        version >= self.next
    }

    pub fn pass(&mut self, version: Version) {
        self.next = self.next.max(Version(version.0 + 1));
    }

    pub fn pass_empty(&mut self, sent: Version, reached: Version) {
        self.next = Version(reached.0 + 1);
        self.last_empty = Some(sent);
    }

    pub fn take_last_empty(&mut self) -> Option<Version> {
        self.last_empty.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_opening_reply_can_be_a_greeting() {
        let mut cursor = Cursor::over(Version(10), Version(20));
        let greeting = Reply {
            batches: 1,
            first_mutations: 0,
            first: Version(9),
        };
        assert!(cursor.is_greeting(greeting));
        cursor.pass(Version(12));
        assert!(!cursor.is_greeting(greeting));
        assert!(!cursor.takes(Version(12)));
        assert!(cursor.takes(Version(13)));
        cursor.pass(Version(19));
        assert!(cursor.is_finished());
    }

    #[test]
    fn an_empty_version_is_told_once() {
        let mut cursor = Cursor::over(Version(1), Version(20));
        cursor.pass_empty(Version(4), Version(6));
        assert_eq!(cursor.next(), Version(7));
        assert_eq!(cursor.take_last_empty(), Some(Version(4)));
        assert_eq!(cursor.take_last_empty(), None);
    }
}
