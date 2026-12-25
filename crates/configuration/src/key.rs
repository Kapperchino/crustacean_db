use bytes::Bytes;
use crustacean_coordination::codec::Coded;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConfigKey {
    pub class: Option<Bytes>,
    pub knob: Bytes,
}

impl ConfigKey {
    pub fn class_label(&self) -> String {
        self.class.as_ref().map_or_else(
            || "[not set]".to_owned(),
            |class| class.escape_ascii().to_string(),
        )
    }
}

impl Coded for ConfigKey {
    fn write(&self, output: &mut Vec<u8>) {
        self.class.write(output);
        self.knob.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            class: Option::read(input)?,
            knob: Bytes::read(input)?,
        })
    }
}
