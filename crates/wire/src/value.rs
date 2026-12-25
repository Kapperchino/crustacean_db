use anyhow::{Context, Result};
use bytes::Bytes;
use crustacean_core::error::ErrorCode;

use crate::{
    builder::{Builder, Position, Slots},
    layout::{Layout, Shape},
    message::{Fields, Message},
};

pub trait Value: Sized {
    const SHAPE: Shape = Shape::OFFSET;

    fn place(&self, builder: &mut Builder) -> Position;

    fn fetch(message: &Message, at: usize) -> Result<Self>;

    fn embed(&self, builder: &mut Builder, slot: usize) {
        let target = self.place(builder);
        builder.link(slot, target);
    }

    fn extract(message: &Message, slot: usize) -> Result<Self> {
        Self::fetch(message, message.follow(slot)?)
    }
}

pub trait Member: Sized {
    const SHAPES: &'static [Shape];

    fn save(&self, slots: &mut Slots<'_>);

    fn load(fields: &mut Fields<'_>) -> Result<Self>;
}

impl<T: Value> Member for T {
    const SHAPES: &'static [Shape] = &[T::SHAPE];

    fn save(&self, slots: &mut Slots<'_>) {
        let slot = slots.take();
        self.embed(slots.builder(), slot);
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let slot = fields.take()?;
        Self::extract(fields.message(), slot)
    }
}

pub struct Choice {
    pub alternative: Option<u8>,
    pub at: usize,
}

pub fn choose<T: Value>(slots: &mut Slots<'_>, alternative: u8, value: &T) {
    let [kind, offset] = [slots.take(), slots.take()];
    let target = value.place(slots.builder());
    slots.builder().embed(kind, &[alternative + 1]);
    slots.builder().link(offset, target);
}

pub fn chosen(fields: &mut Fields<'_>) -> Result<Choice> {
    let [kind, offset] = [fields.take()?, fields.take()?];
    let [kind] = fields.message().array(kind)?;
    Ok(Choice {
        alternative: kind.checked_sub(1),
        at: fields.message().follow(offset)?,
    })
}

impl<T: Value> Member for Option<T> {
    const SHAPES: &'static [Shape] = Shape::UNION;

    fn save(&self, slots: &mut Slots<'_>) {
        match self {
            Some(value) => choose(slots, 0, value),
            None => {
                let _ = [slots.take(), slots.take()];
            }
        }
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let choice = chosen(fields)?;
        choice
            .alternative
            .map(|_| T::fetch(fields.message(), choice.at))
            .transpose()
    }
}

impl<T: Value> Member for Result<T, ErrorCode> {
    const SHAPES: &'static [Shape] = Shape::UNION;

    fn save(&self, slots: &mut Slots<'_>) {
        match self {
            Err(error) => choose(slots, 0, error),
            Ok(value) => choose(slots, 1, value),
        }
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let choice = chosen(fields)?;
        match choice.alternative.context("a result holds nothing")? {
            0 => ErrorCode::fetch(fields.message(), choice.at).map(Err),
            _ => T::fetch(fields.message(), choice.at).map(Ok),
        }
    }
}

impl<T: Value> Value for Vec<T> {
    fn place(&self, builder: &mut Builder) -> Position {
        builder.vector(self.len(), T::SHAPE, |builder, index, slot| {
            self[index].embed(builder, slot);
        })
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        message
            .elements(at, T::SHAPE.size)?
            .map(|slot| T::extract(message, slot))
            .collect()
    }
}

impl Value for Bytes {
    fn place(&self, builder: &mut Builder) -> Position {
        builder.blob(self.len(), |out| out.copy_from_slice(self))
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        message.blob(at)
    }
}

impl Value for String {
    fn place(&self, builder: &mut Builder) -> Position {
        builder.blob(self.len(), |out| out.copy_from_slice(self.as_bytes()))
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Ok(Self::from_utf8(message.blob(at)?.into())?)
    }
}

pub struct Alone<'a, T>(pub &'a T);

impl<T: Member> Alone<'_, T> {
    const LAYOUT: &'static Layout = &Layout::of(&[T::SHAPES]);

    pub fn place(&self, builder: &mut Builder) -> Position {
        builder.table(Self::LAYOUT, |slots| self.0.save(slots))
    }
}

#[macro_export]
macro_rules! inline {
    ($kind:ty, $shape:expr, $pack:expr, $unpack:expr) => {
        impl $crate::value::Value for $kind {
            const SHAPE: $crate::layout::Shape = $shape;

            fn place(&self, builder: &mut $crate::builder::Builder) -> $crate::builder::Position {
                builder.push(&$pack(*self))
            }

            fn fetch(message: &$crate::message::Message, at: usize) -> anyhow::Result<Self> {
                message.array(at).and_then($unpack)
            }

            fn embed(&self, builder: &mut $crate::builder::Builder, slot: usize) {
                builder.embed(slot, &$pack(*self));
            }

            fn extract(message: &$crate::message::Message, slot: usize) -> anyhow::Result<Self> {
                Self::fetch(message, slot)
            }
        }
    };
}

macro_rules! numbers {
    ($($kind:ty)*) => {
        $(inline!($kind, Shape::scalar(size_of::<$kind>()), <$kind>::to_le_bytes, |bytes| {
            Ok(<$kind>::from_le_bytes(bytes))
        });)*
    };
}

numbers!(u8 u16 u32 u64 i8 i16 i32 i64 f64);

#[macro_export]
macro_rules! table {
    ($name:ident $(= $identifier:expr)? => { $($field:ident: $kind:ty),* $(,)? }) => {
        #[derive(Clone, Debug, PartialEq)]
        pub struct $name {
            $(pub $field: $kind),*
        }

        impl $crate::value::Value for $name {
            fn place(
                &self,
                builder: &mut $crate::builder::Builder,
            ) -> $crate::builder::Position {
                const LAYOUT: &$crate::layout::Layout =
                    &$crate::layout::Layout::of(&[$(<$kind as $crate::value::Member>::SHAPES),*]);
                builder.table(LAYOUT, |_slots| {
                    $($crate::value::Member::save(&self.$field, _slots);)*
                })
            }

            fn fetch(message: &$crate::message::Message, at: usize) -> anyhow::Result<Self> {
                let mut _fields = message.table(at)?;
                Ok(Self {
                    $($field: anyhow::Context::context(
                        $crate::value::Member::load(&mut _fields),
                        concat!(stringify!($name), "::", stringify!($field)),
                    )?),*
                })
            }
        }

        $(impl $crate::identity::Identified for $name {
            const IDENTIFIER: u32 = $identifier;
        })?
    };
}
