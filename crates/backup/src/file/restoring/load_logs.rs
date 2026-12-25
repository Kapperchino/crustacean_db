use crate::file::restoring::writing::write_limit;
use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    actor::Actor,
    database::{Database, Dialect, Transaction, persevere},
    file::decoding::read_logs,
    file::{
        depot::{ACCESS, Archive, Block, Completion, Depot, Errand, Shop, Trade},
        restoring::{
            filter::Filter,
            records::{FileKind, RestoreFile, RestoreRecords, check_lock},
            writing::{FILE, LENGTH, OFFSET, Pace, Share, write_shares},
        },
        schema::MISSING,
    },
    task_bucket::{milestone::Milestone, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "restore_log_data",
    version: 1,
};

pub struct BlockOrder {
    pub file: RestoreFile,
    pub block: Block,
    pub batch: Milestone,
}

pub fn begin_block_order<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &RestoreRecords,
    order: BlockOrder,
) -> Actor<Bytes> {
    let (shop, transaction) = (shop.clone(), transaction.clone());
    let records = records.clone();
    Actor::launch(async move {
        let trade = match order.file.kind {
            FileKind::Log => TRADE,
            FileKind::Range => super::load_range::TRADE,
        };
        let errand = Errand {
            settings: vec![
                FILE.to(&order.file),
                OFFSET.to(&order.block.offset),
                LENGTH.to(&order.block.bytes),
            ],
            ..Errand::new(trade, &records.0, Completion::Joining(order.batch))
        };
        shop.send(&transaction, errand).await
    })
}

fn about(event: Event, records: &RestoreRecords, file: &RestoreFile, block: Block) -> Event {
    event
        .repeated(Repetition::OncePerMinute)
        .detail(c"RestoreUID", records.job())
        .detail(c"FileName", file.label())
        .detail(c"FileBeginVersion", file.version.0)
        .detail(c"FileEndVersion", file.end.0)
        .detail(c"FileSize", file.bytes)
        .detail(c"ReadOffset", block.offset)
        .detail(c"ReadLen", block.bytes)
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let records = RestoreRecords::of_task(&task)?;
    let file = FILE.demand(&task)?;
    let block = Block {
        offset: OFFSET.demand(&task)?,
        bytes: LENGTH.demand(&task)?,
    };
    let start = unsigned(Severity::Info, c"FileRestoreLogStart");
    shop.host()
        .report(about(start, &records, &file, block).detail(c"TaskInstance", 0_i64));
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let (archive, ranges) = persevere(&transaction, &ACCESS, async |transaction| {
        let described = transaction.property(&records.container()).await?;
        let archive = shop.depot.archive(&described.ok_or(MISSING)?)?;
        let archive = archive.through_proxy()?;
        let ranges = records.ranges(&shop, transaction).await?;
        shop.check_version(&database, &task, TRADE).await?;
        shop.keep_running(transaction, &task).await?;
        Ok((archive, ranges))
    })
    .await?;
    let source = archive.open(&file.name).await?;
    let original = read_logs(&shop, &source, block).await?;
    let read = original.len();
    let filter = Filter::from(ranges.as_slice());
    if shop.host().scrutinizes() && !filter.is_coalesced() {
        Err(Fault::violated("equal neighbours were coalesced"))?;
    }
    let rows = filter.wanted(original, shop.knobs().block_versions)?;
    let prefix = records.loaded_logs();
    let limit = write_limit(&shop, FileKind::Log);
    let write = async |share: Share| {
        let sizes = rows[share.start..]
            .iter()
            .map(|row| prefix.len() + row.key.len() + row.value.len());
        let taken = share.end(sizes);
        for row in &rows[share.start..taken.start] {
            let key = [prefix.as_ref(), &row.key].concat();
            transaction.set(&key, &row.value)?;
        }
        let locked = Actor::launch({
            let (transaction, job) = (transaction.clone(), records.job());
            async move { check_lock(&transaction, job).await }
        });
        shop.keep_running(&transaction, &task).await?;
        locked.await?;
        records.bytes_written().add(&transaction, taken.bytes)?;
        transaction.commit().await?;
        let Version(committed) = transaction.committed_version();
        let event = unsigned(Severity::Info, c"FileRestoreCommittedLog");
        shop.host().report(
            about(event, &records, &file, block)
                .detail(c"CommitVersion", committed)
                .detail(c"StartIndex", share.start)
                .detail(c"EndIndex", taken.start)
                .detail(c"RecordCountOriginal", read)
                .detail(c"RecordCountFiltered", rows.len())
                .detail(c"Bytes", taken.bytes)
                .detail(c"TaskInstance", 0_i64),
        );
        Ok(taken.start)
    };
    write_shares(
        &transaction,
        rows.len(),
        limit,
        Pace::WhileRowsRemain,
        write,
    )
    .await
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = RestoreRecords::of_task(&task)?;
    records.blocks_finished().add(&transaction, 1)?;
    shop.settle(&transaction, &task).await
}
