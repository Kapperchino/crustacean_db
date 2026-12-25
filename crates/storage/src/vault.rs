use crustacean_runtime::host::Operation;

pub struct Envelope {
    pub header: Vec<u8>,
    pub contents: Vec<u8>,
}

pub trait Vault {
    fn refresh(&self) -> Operation<()>;
    fn seal(&self, plain: &[u8]) -> Envelope;
    fn open(&self, header: &[u8], contents: &[u8]) -> Operation<Vec<u8>>;
}
