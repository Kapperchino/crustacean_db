pub const LEAD: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    pub size: usize,
    pub align: usize,
}

impl Shape {
    pub const OFFSET: Self = Self::scalar(4);
    pub const UNION: &'static [Self] = &[Self::scalar(1), Self::OFFSET];
    const NOTHING: Self = Self { size: 0, align: 1 };
    const LARGEST: usize = 16;

    pub const fn scalar(size: usize) -> Self {
        Self { size, align: size }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    slots: usize,
    offsets: [u16; Self::MAX_SLOTS],
    size: usize,
    align: usize,
    encoded: [u8; Self::MAX_ENCODED],
}

impl Layout {
    const MAX_SLOTS: usize = 40;
    const MAX_ENCODED: usize = 2 * (Self::MAX_SLOTS + 2);

    pub const fn of(members: &[&[Shape]]) -> Self {
        let mut shapes = [Shape::NOTHING; Self::MAX_SLOTS];
        let mut slots = 0;
        let mut align = LEAD;
        let mut member = 0;
        while member < members.len() {
            let mut part = 0;
            while part < members[member].len() {
                shapes[slots] = members[member][part];
                align = larger(align, shapes[slots].align);
                slots += 1;
                part += 1;
            }
            member += 1;
        }
        let mut offsets = [0; Self::MAX_SLOTS];
        let mut end = LEAD;
        let mut size = Shape::LARGEST;
        while size > 0 {
            let mut slot = 0;
            while slot < slots {
                if shapes[slot].size == size {
                    offsets[slot] = end as u16;
                    end += size;
                }
                slot += 1;
            }
            size /= 2;
        }
        let mut encoded = [0; Self::MAX_ENCODED];
        let mut entry = 0;
        while entry < slots + 2 {
            let number = match entry {
                0 => 2 * (slots as u16 + 2),
                1 => end as u16,
                entry => offsets[entry - 2],
            };
            [encoded[2 * entry], encoded[2 * entry + 1]] = number.to_le_bytes();
            entry += 1;
        }
        Self {
            slots,
            offsets,
            size: end,
            align,
            encoded,
        }
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn align(&self) -> usize {
        self.align
    }

    pub fn offset(&self, slot: usize) -> usize {
        usize::from(self.offsets[..self.slots][slot])
    }

    pub fn encoded(&self) -> &[u8] {
        &self.encoded[..2 * (self.slots + 2)]
    }
}

const fn larger(left: usize, right: usize) -> usize {
    match left > right {
        true => left,
        false => right,
    }
}
