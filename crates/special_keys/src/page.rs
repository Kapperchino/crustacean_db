use crustacean_backup::database::Row;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Edge {
    #[default]
    Within,
    Reached,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Remainder {
    #[default]
    Nothing,
    More,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    pub rows: Vec<Row>,
    pub begin: Edge,
    pub end: Edge,
    pub remainder: Remainder,
}
