use bytes::Bytes;
use crustacean_runtime::coded;

use crate::{generation::Generation, mutation::Annotation};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Amendment {
    pub document: Bytes,
    pub size: i64,
}

coded!(Amendment { document, size });

#[derive(Clone, Debug, PartialEq)]
pub struct Proposal {
    pub generation: Generation,
    pub amendments: Vec<Bytes>,
    pub annotation: Annotation,
}

coded!(Proposal {
    generation,
    amendments,
    annotation,
});

#[derive(Clone, Debug, Default)]
pub struct Draft {
    amendments: Vec<Amendment>,
    description: Bytes,
}

impl Draft {
    pub fn amend(&mut self, amendment: Amendment) {
        self.amendments.push(amendment);
    }

    pub fn describe(&mut self, description: Bytes) {
        self.description = description;
    }

    pub fn size(&self) -> i64 {
        let amendments: i64 = self.amendments.iter().map(|amendment| amendment.size).sum();
        amendments + self.description.len() as i64
    }

    pub fn proposed(&self, generation: Generation, timestamp: f64) -> Proposal {
        Proposal {
            generation,
            amendments: self
                .amendments
                .iter()
                .map(|amendment| amendment.document.clone())
                .collect(),
            annotation: Annotation {
                timestamp,
                description: self.description.clone(),
            },
        }
    }
}
