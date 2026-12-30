use std::{fmt, marker::PhantomData};

use anyhow::Result;
use bytes::Bytes;
use crustacean_core::error::ErrorCode;

use crate::{
    builder::{Builder, Position},
    identity::{Identified, Wrapper},
    interface::common::TenantInfo,
    message::Message,
    packet::packet,
    table,
    uid::Uid,
    value::Value,
};

table!(ReplyToken => { token: Uid });

pub struct ReplyPromise<T> {
    token: Uid,
    answer: PhantomData<fn() -> T>,
}

impl<T> ReplyPromise<T> {
    pub fn to(token: Uid) -> Self {
        Self {
            token,
            answer: PhantomData,
        }
    }

    pub fn token(&self) -> Uid {
        self.token
    }
}

impl<T: Identified + Value> ReplyPromise<T> {
    pub fn answer(&self, outcome: Result<T, ErrorCode>) -> Bytes {
        packet(self.token, &outcome)
    }
}

impl<T> Clone for ReplyPromise<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ReplyPromise<T> {}

impl<T> PartialEq for ReplyPromise<T> {
    fn eq(&self, other: &Self) -> bool {
        self.token == other.token
    }
}

impl<T> fmt::Debug for ReplyPromise<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ReplyPromise({})", self.token)
    }
}

impl<T> Value for ReplyPromise<T> {
    fn place(&self, builder: &mut Builder) -> Position {
        ReplyToken { token: self.token }.place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        ReplyToken::fetch(message, at).map(|reply| Self::to(reply.token))
    }
}

impl<T: Identified> Identified for ReplyPromise<T> {
    const IDENTIFIER: u32 = Wrapper::Reply.around(T::IDENTIFIER);
}

impl<T: Identified + Value + Send + Sync> Request for ReplyPromise<T> {
    type Reply = T;

    fn reply(&self) -> Self {
        *self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Trusted,
    Everyone,
}

pub trait Request: Identified + Value + Send {
    type Reply: Identified + Value + Send + Sync;

    const AUDIENCE: Audience = Audience::Trusted;

    fn reply(&self) -> ReplyPromise<Self::Reply>;

    fn tenant(&self) -> Option<&TenantInfo> {
        None
    }
}

pub trait Streamed {
    fn acknowledgements(&self) -> Option<Uid>;
    fn sequence(&self) -> u16;
    fn expected_bytes(&self) -> i64;
}

pub trait Balanced: Sized {
    fn failed(error: ErrorCode) -> Self;

    fn balanced(outcome: Result<Self, ErrorCode>) -> Result<Self, ErrorCode> {
        outcome.or_else(|error| Ok(Self::failed(error)))
    }
}

#[macro_export]
macro_rules! requests {
    ($($request:ident -> $reply:ty $(as $audience:ident)? $(where $tenant:ident)?),* $(,)?) => {
        $(impl $crate::reply::Request for $request {
            type Reply = $reply;

            $(const AUDIENCE: $crate::reply::Audience = $crate::reply::Audience::$audience;)?

            fn reply(&self) -> $crate::reply::ReplyPromise<$reply> {
                self.reply
            }

            $(fn tenant(&self) -> Option<&$crate::interface::common::TenantInfo> {
                Some(&self.$tenant)
            })?
        })*
    };
}
