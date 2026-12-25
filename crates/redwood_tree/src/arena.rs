const TINY_HEADER: usize = 6;
const HEADER: usize = 32;
const REFERENCE: usize = 16;
const SMALLEST: usize = 32;
const SMALL: usize = 64;
const SMALLEST_SHARED: usize = 128;
const LARGEST_POOLED: usize = 8192;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Block {
    #[default]
    Vacant,
    Tiny {
        size: usize,
        used: usize,
    },
    Linked {
        size: usize,
        used: usize,
        reachable: usize,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArenaSize(Block);

impl ArenaSize {
    pub fn allocate(&mut self, bytes: usize) {
        self.0 = match self.0 {
            Block::Tiny { size, used } if size - used >= bytes => Block::Tiny {
                size,
                used: used + bytes,
            },
            Block::Linked {
                size,
                used,
                reachable,
            } if size - used >= bytes => Block::Linked {
                size,
                used: used + bytes,
                reachable,
            },
            full => full.extended(bytes),
        };
    }

    pub fn estimate(&self) -> usize {
        self.0.reachable()
    }
}

impl Block {
    fn reachable(self) -> usize {
        match self {
            Self::Vacant => 0,
            Self::Tiny { size, .. } => size,
            Self::Linked { reachable, .. } => reachable,
        }
    }

    fn size(self) -> usize {
        match self {
            Self::Vacant => 0,
            Self::Tiny { size, .. } | Self::Linked { size, .. } => size,
        }
    }

    fn reference(self) -> usize {
        match self {
            Self::Vacant => 0,
            Self::Tiny { .. } | Self::Linked { .. } => REFERENCE,
        }
    }

    fn extended(self, bytes: usize) -> Self {
        let required = bytes + HEADER + self.reference();
        let added = self.successor_size(required);
        match self {
            Self::Vacant if bytes <= SMALLEST - TINY_HEADER => Self::tiny(SMALLEST, bytes),
            Self::Vacant if bytes <= SMALL - TINY_HEADER => Self::tiny(SMALL, bytes),
            Self::Linked {
                size,
                used,
                reachable,
            } if added > LARGEST_POOLED && size - used >= added - bytes => Self::Linked {
                size,
                used: used + REFERENCE,
                reachable: reachable + added,
            },
            Self::Vacant | Self::Tiny { .. } | Self::Linked { .. } => Self::Linked {
                size: added,
                used: required,
                reachable: added + self.reachable(),
            },
        }
    }

    fn successor_size(self, required: usize) -> usize {
        let grown = match required {
            0..=LARGEST_POOLED => {
                required.max((self.size() * 2).min(LARGEST_POOLED.max(required * 4)))
            }
            _ => required,
        };
        match grown {
            0..=LARGEST_POOLED => grown.next_power_of_two().max(SMALLEST_SHARED),
            _ => grown,
        }
    }

    fn tiny(size: usize, bytes: usize) -> Self {
        Self::Tiny {
            size,
            used: TINY_HEADER + bytes,
        }
    }
}
