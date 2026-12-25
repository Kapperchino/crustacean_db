use bytes::{Buf, Bytes};

use crate::fault::Fault;

#[macro_export]
macro_rules! coded {
    ($name:ident { $($field:ident),* $(,)? }) => {
        impl $crate::codec::Coded for $name {
            fn write(&self, output: &mut Vec<u8>) {
                $($crate::codec::Coded::write(&self.$field, output);)*
            }

            fn read(input: &mut bytes::Bytes) -> Result<Self, $crate::fault::Fault> {
                $(let $field = $crate::codec::Coded::read(input)?;)*
                Ok(Self { $($field),* })
            }
        }
    };
}

pub trait Coded: Sized {
    fn write(&self, output: &mut Vec<u8>);

    fn read(input: &mut Bytes) -> Result<Self, Fault>;

    fn encoded(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.write(&mut output);
        output
    }

    fn decoded(mut input: Bytes) -> Result<Self, Fault> {
        Self::read(&mut input)
    }
}

impl Coded for () {
    fn write(&self, _output: &mut Vec<u8>) {}

    fn read(_input: &mut Bytes) -> Result<Self, Fault> {
        Ok(())
    }
}

impl Coded for u64 {
    fn write(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.to_le_bytes());
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        input
            .try_get_u64_le()
            .map_err(|_| Fault::violated("the message holds a 64-bit number"))
    }
}

impl Coded for i64 {
    fn write(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.to_le_bytes());
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        input
            .try_get_i64_le()
            .map_err(|_| Fault::violated("the message holds a signed 64-bit number"))
    }
}

impl Coded for i32 {
    fn write(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.to_le_bytes());
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        input
            .try_get_i32_le()
            .map_err(|_| Fault::violated("the message holds a signed 32-bit number"))
    }
}

impl Coded for f64 {
    fn write(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.to_le_bytes());
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        input
            .try_get_f64_le()
            .map_err(|_| Fault::violated("the message holds a decimal"))
    }
}

impl Coded for bool {
    fn write(&self, output: &mut Vec<u8>) {
        output.push(u8::from(*self));
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        input
            .try_get_u8()
            .map(|flag| flag != 0)
            .map_err(|_| Fault::violated("the message holds a flag"))
    }
}

impl Coded for Bytes {
    fn write(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&(self.len() as u32).to_le_bytes());
        output.extend_from_slice(self);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        let length = input
            .try_get_u32_le()
            .map_err(|_| Fault::violated("the message holds a length"))?
            as usize;
        (length <= input.len())
            .then(|| input.split_to(length))
            .ok_or_else(|| Fault::violated("the message holds the whole text"))
    }
}

impl<T: Coded> Coded for Option<T> {
    fn write(&self, output: &mut Vec<u8>) {
        self.is_some().write(output);
        self.iter().for_each(|value| value.write(output));
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input)?.then(|| T::read(input)).transpose()
    }
}

impl<T: Coded> Coded for Vec<T> {
    fn write(&self, output: &mut Vec<u8>) {
        (self.len() as i32).write(output);
        self.iter().for_each(|value| value.write(output));
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        let count = i32::read(input)?;
        (0..count).map(|_| T::read(input)).collect()
    }
}
