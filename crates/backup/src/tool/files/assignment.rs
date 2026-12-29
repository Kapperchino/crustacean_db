use crustacean_runtime::fault::Fault;

use crate::{
    file::submission::Place,
    tool::{
        files::{
            conversion::Conversion,
            converting::{ConvertKnobs, convert},
            inspecting::Inspector,
            inspection::Search,
        },
        office::Office,
        settings::Settings,
    },
};

pub enum FileErrand {
    Convert(Conversion),
    Inspect(Search),
}

impl FileErrand {
    pub fn settings(&self) -> &Settings {
        match self {
            Self::Convert(conversion) => &conversion.settings,
            Self::Inspect(search) => &search.inspection.settings,
        }
    }

    fn container(&self) -> &str {
        match self {
            Self::Convert(conversion) => conversion.container(),
            Self::Inspect(search) => search.container(),
        }
    }
}

pub struct FileAssignment<O: Office> {
    office: O,
    errand: FileErrand,
    shelf: O::Shelf,
}

impl<O: Office> FileAssignment<O> {
    pub fn prepare(office: O, errand: FileErrand) -> Result<Self, Fault> {
        let shelf = office.open(&Place {
            url: errand.container().to_string().into(),
            proxy: None,
            key_file: None,
        })?;
        Ok(Self {
            office,
            errand,
            shelf,
        })
    }

    pub async fn run(self, knobs: ConvertKnobs) -> Result<(), Fault> {
        let (office, shelf) = (&self.office, &self.shelf);
        match &self.errand {
            FileErrand::Convert(conversion) => convert(office, shelf, conversion, &knobs).await,
            FileErrand::Inspect(search) => {
                let inspector = Inspector::new(office, shelf, search, knobs.versions_per_hash);
                inspector.run().await
            }
        }
    }
}
