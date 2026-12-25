use crate::{
    inquiry::{UniqueId, WantedKey},
    json::Json,
    key::DomainId,
    rest::{reading::tag, tokens::Tokens},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UrlRefresh {
    Wanted,
    Unwanted,
}

pub enum Question<'a> {
    KnownKeys(&'a [WantedKey]),
    LatestKeys(&'a [DomainId]),
    Metadata(&'a [DomainId]),
}

impl Question<'_> {
    fn subject(&self) -> &'static str {
        match self {
            Self::KnownKeys(_) | Self::LatestKeys(_) => tag::KEY_DETAILS,
            Self::Metadata(_) => tag::METADATA_DETAILS,
        }
    }

    fn details(&self) -> Json {
        match self {
            Self::KnownKeys(wanted) => array(wanted, |wanted| {
                let domain = wanted.domain.map(|domain| Json::Integer(domain.0.into()));
                Json::object([(tag::KEY_ID, Json::Integer(wanted.key.0.into()))])
                    .with(tag::KEY_DOMAIN, domain)
            }),
            Self::LatestKeys(domains) => array(domains, |domain| {
                Json::object([(tag::KEY_DOMAIN, Json::Integer(domain.0.into()))])
            }),
            Self::Metadata(domains) => array(domains, |domain| {
                Json::object([(tag::METADATA_DOMAIN, Json::Integer(domain.0.into()))])
            }),
        }
    }
}

fn array<T>(items: &[T], describe: impl Fn(&T) -> Json) -> Json {
    Json::Array(items.iter().map(describe).collect())
}

pub struct Letter<'a> {
    pub version: i32,
    pub question: Question<'a>,
    pub tokens: &'a Tokens,
    pub refresh: UrlRefresh,
    pub trace: Option<UniqueId>,
}

impl From<&Letter<'_>> for Json {
    fn from(letter: &Letter<'_>) -> Self {
        let tokens = letter.tokens.iter().map(|(name, token)| {
            Self::object([
                (tag::TOKEN_NAME, Self::Text(name.to_vec())),
                (tag::TOKEN_VALUE, Self::Text(token.value.to_vec())),
            ])
        });
        let trace = letter.trace.map(|trace| trace.to_string().into_bytes());
        Self::object([
            (tag::VERSION, Self::Integer(letter.version.into())),
            (letter.question.subject(), letter.question.details()),
            (tag::TOKENS, Self::Array(tokens.collect())),
            (
                tag::REFRESH_URLS,
                Self::Boolean(letter.refresh == UrlRefresh::Wanted),
            ),
        ])
        .with(tag::TRACE, trace.map(Self::Text))
    }
}
