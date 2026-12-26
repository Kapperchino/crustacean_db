use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Isolation, persevere},
    file::{
        depot::ACCESS,
        records::{BACKUP_AGENT, claims_of},
    },
    tool::console::Console,
};

const MOST_TAGS: i32 = 1_000_000;

pub async fn list_tags(database: &impl Database, console: &impl Console) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let claims = claims_of(BACKUP_AGENT);
    persevere(&transaction, &ACCESS, async |transaction| {
        let tags = claims
            .all(transaction, MOST_TAGS, Isolation::Serializable)
            .await?;
        tags.iter().for_each(|entry| {
            let tag = String::from_utf8_lossy(&entry.key);
            console.say(&format!("{tag}\n"));
        });
        Ok(())
    })
    .await
}
