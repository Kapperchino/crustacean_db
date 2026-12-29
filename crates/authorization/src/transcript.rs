use base64::{
    Engine, alphabet,
    engine::{
        DecodePaddingMode,
        general_purpose::{GeneralPurpose, GeneralPurposeConfig},
    },
};

const CONFIGURATION: GeneralPurposeConfig =
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true);
const STANDARD: GeneralPurpose = GeneralPurpose::new(&alphabet::STANDARD, CONFIGURATION);
const LINK: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    CONFIGURATION
        .with_encode_padding(false)
        .with_decode_padding_mode(DecodePaddingMode::RequireNone),
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Standard,
    Link,
}

impl Dialect {
    fn engine(self) -> &'static GeneralPurpose {
        match self {
            Self::Standard => &STANDARD,
            Self::Link => &LINK,
        }
    }

    pub fn encode(self, plain: &[u8]) -> String {
        self.engine().encode(plain)
    }

    pub fn decode(self, code: &[u8]) -> Option<Vec<u8>> {
        self.engine().decode(code).ok()
    }

    pub fn encoded_length(self, plain: usize) -> usize {
        match self {
            Self::Standard => plain.div_ceil(3) * 4,
            Self::Link => (plain * 4).div_ceil(3),
        }
    }

    pub fn decoded_length(self, code: usize) -> Option<usize> {
        match (self, code % 4) {
            (Self::Standard, _) => Some(code / 4 * 3),
            (Self::Link, 1) => None,
            (Self::Link, _) => Some(code * 3 / 4),
        }
    }
}
