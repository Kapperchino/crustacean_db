use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::Host,
};

pub struct Whitelist(Vec<Bytes>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    Granted,
    Denied,
}

impl Whitelist {
    pub fn read(host: &impl Host, paths: &[u8]) -> Self {
        let debug = |kind| Event::new(Severity::Debug, kind).by(Reporter::Nobody);
        host.report(debug(c"BinPathConverter").detail(c"Input", paths));
        let paths = paths
            .split(|byte| *byte == b',')
            .filter_map(|path| {
                let start = path.iter().position(|byte| *byte != b' ');
                start.map(|start| Bytes::copy_from_slice(&path[start..]))
            })
            .inspect(|path| host.report(debug(c"BinPathItem").detail(c"Element", path)));
        Self(paths.collect())
    }

    pub fn permission(&self, host: &impl Host, path: &[u8]) -> Permission {
        let told = |kind| Event::info(kind).by(Reporter::Nobody);
        host.report(told(c"BinPath").detail(c"Value", path));
        self.0
            .iter()
            .for_each(|allowed| host.report(told(c"Element").detail(c"Value", allowed)));
        match self.0.iter().any(|allowed| allowed == path) {
            true => Permission::Granted,
            false => Permission::Denied,
        }
    }
}
