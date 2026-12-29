use crustacean_web::destination::is_reachable;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proxy(String);

impl Proxy {
    pub fn parse(text: &str) -> Option<Self> {
        is_reachable(text).then(|| Self(text.into()))
    }

    pub fn text(&self) -> &str {
        &self.0
    }
}
