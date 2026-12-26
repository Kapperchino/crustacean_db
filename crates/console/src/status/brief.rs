use super::{Document, Mismatch};

const UNAVAILABLE: &str = "The database is unavailable; type `status' for more information.\n";
const AVAILABLE: &str = "The database is available.\n";
const TROUBLED: &str =
    "The database is available, but has issues (type 'status' for more information).\n";
const UNDETERMINED: &str =
    "Unable to determine database state, type 'status' for more information.\n";
const STALE_FILE: &str =
    "WARNING: The cluster file is not up to date. Type 'status' for more information.\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Brief {
    pub text: String,
    pub warning: Option<&'static str>,
}

fn state(client: Document<'_>) -> Result<&'static str, Mismatch> {
    let database: Document = client.demand("database_status")?;
    Ok(
        match (
            database.demand("available")?,
            database.demand::<bool>("healthy"),
        ) {
            (false, _) => UNAVAILABLE,
            (true, Ok(true)) => AVAILABLE,
            (true, _) => TROUBLED,
        },
    )
}

pub fn brief(root: Document<'_>) -> Brief {
    let client = root.demand::<Document>("client");
    let state = client.and_then(|client| Ok((client, state(client)?)));
    let checked =
        state.map(|(client, state)| (state, client.get::<bool>("cluster_file.up_to_date")));
    let (text, warning) = match checked {
        Err(_) => (UNDETERMINED.into(), None),
        Ok((state, Err(_))) => (format!("{state}{UNDETERMINED}"), None),
        Ok((state, Ok(Some(true)))) => (state.into(), None),
        Ok((state, Ok(_))) => (state.into(), Some(STALE_FILE)),
    };
    Brief { text, warning }
}
