mod blobs;
mod brief;
mod closing;
mod cluster;
mod configuration;
mod data;
mod document;
mod layers;
mod messages;
mod opening;
mod processes;
mod recovery;
mod report;
mod workload;

pub use brief::{Brief, brief};
pub use document::{Document, Mismatch, Readable, arranged, bytes};
pub use report::{Detail, report};

use document::letters;

use crate::text::wrapped_with_breaks;

fn wrapped(text: &str) -> String {
    match text {
        "" => "\n".into(),
        text => letters(&wrapped_with_breaks(&bytes(text))),
    }
}

fn section<T>(
    out: &mut String,
    apology: &str,
    write: impl FnOnce(&mut String) -> Result<T, Mismatch>,
) -> Option<T> {
    let start = out.len();
    let written = write(out);
    if written.is_err() {
        out.truncate(start);
        out.push_str(apology);
    }
    written.ok()
}
