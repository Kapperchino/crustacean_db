use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    binding::{Reach, Shape},
    disk::Storage,
    envelope::{self, Kind},
    faults::{self, report_failure},
    geometry::Geometry,
    header::{
        CommitHeader, Edition, FORMAT, HEADER_BLOCK, IDENTIFIER, QueueStates, RESERVED_PAGES,
    },
    ids::{PageId, QueueId, Version},
    leaf::Position,
    page::Page,
    pager::{Durability, Header, Pager, Queues},
    platform::{Platform, Presence},
    queue::{Counts, QueueState},
    space::Space,
};

const UNCREATED: QueueState = QueueState {
    id: QueueId(0),
    shape: Shape::Scattered,
    head: Position {
        page: PageId::NONE,
        offset: 0,
    },
    tail: PageId::NONE,
    counts: Counts {
        pages: 0,
        records: 0,
    },
    reach: Reach::UNKNOWN,
};

const INITIAL_QUEUES: QueueStates = QueueStates {
    free: UNCREATED,
    free_extents: UNCREATED,
    used_extents: UNCREATED,
    delayed: UNCREATED,
    remaps: UNCREATED,
};

enum Survivor<P> {
    Primary(P),
    Backup(P),
}

#[derive(Clone, Copy)]
enum Remedy {
    Nothing,
    Backup,
}

impl Remedy {
    fn against(fault: Fault) -> Self {
        match [
            faults::UNSUPPORTED_HEADER,
            faults::UNSUPPORTED_ENCODING,
            faults::DAMAGED_PAYLOAD,
            faults::DAMAGED_HEADER,
        ]
        .iter()
        .any(|repairable| repairable.code == fault.code)
        {
            true => Self::Backup,
            false => Self::Nothing,
        }
    }
}

enum Reading {
    Underway,
    Finished,
}

struct PrimaryRead<'a, F: Platform> {
    recovery: &'a Recovery<F>,
    reading: Reading,
}

impl<F: Platform> Drop for PrimaryRead<'_, F> {
    fn drop(&mut self) {
        if let Reading::Underway = self.reading {
            self.recovery
                .report_primary(Fault::CANCELLED, Remedy::Nothing);
        }
    }
}

pub struct Recovery<F: Platform>(pub Rc<Pager<F>>);

impl<F: Platform> Recovery<F> {
    pub async fn run(self) -> Result<(), Fault> {
        let pager = &self.0;
        let presence = pager.disk.open(&pager.settings.path).await?;
        pager.resize(Geometry::new(HEADER_BLOCK, HEADER_BLOCK));
        match presence {
            Presence::Existing => self.reopen().await?,
            Presence::Absent => self.create(),
        }
        if let Storage::File = pager.disk.storage() {
            pager.disk.size().await?;
        }
        pager.platform.recovered(presence)
    }

    fn create(&self) {
        let pager = &self.0;
        let settings = &pager.settings;
        let page = pager.blank();
        page.write(|bytes| envelope::prepare(bytes, Kind::Header, 0));
        page.reveal();
        pager.resize(Geometry::new(settings.page_size, settings.extent_size));
        pager.disk.set_file_bytes(0);
        pager.install_header(Header {
            contents: CommitHeader {
                format: FORMAT,
                queue_count: 0,
                page_size: settings.page_size as u32,
                page_count: RESERVED_PAGES,
                extent_size: settings.extent_size as u32,
                committed: Version::INVALID,
                oldest: Version::INVALID,
                record: Bytes::new(),
                queues: INITIAL_QUEUES,
            },
            page,
        });
        let queues = Queues::create(pager);
        let states = queues.states();
        pager.install_queues(queues);
        pager.change(|header| header.queues = states);
        pager.encode_header();
        pager.settle_header();
    }

    async fn reopen(&self) -> Result<(), Fault> {
        let pager = &self.0;
        pager.durability.set(Durability::Established);
        let bytes = pager.disk.size().await?;
        match bytes < 2 * HEADER_BLOCK as i64 {
            true => Err(faults::NOT_INITIALIZED),
            false => self.reload(bytes).await,
        }
    }

    async fn reload(&self, bytes: i64) -> Result<(), Fault> {
        let pager = &self.0;
        let survivor = self.surviving_header().await?;
        let page = match &survivor {
            Survivor::Primary(page) | Survivor::Backup(page) => page.clone(),
        };
        let contents = self.decode(&page)?;
        let states = contents.queues.clone();
        let geometry = Geometry::new(contents.page_size as usize, contents.extent_size as usize);
        pager.resize(geometry);
        pager.disk.set_file_bytes(bytes);
        self.note_mismatch(geometry);
        pager.install_header(Header { contents, page });
        pager.install_queues(Queues::recover(pager, &states));
        self.replay_remaps().await?;
        pager.clear_extents();
        if let Survivor::Backup(page) = survivor {
            pager.write_header(PageId::PRIMARY_HEADER, page).await?;
            pager.finish_writes().await?;
            pager.disk.sync().await?;
        }
        pager.settle_header();
        pager.queues().remaps.reset_head();
        pager.start_cleanup();
        Ok(())
    }

    async fn surviving_header(&self) -> Result<Survivor<F::Page>, Fault> {
        match self.primary_header().await {
            Ok(page) => Ok(Survivor::Primary(page)),
            Err(fault) => {
                let remedy = Remedy::against(fault);
                self.report_primary(fault, remedy);
                match remedy {
                    Remedy::Backup => self.backup_header().await.map(Survivor::Backup),
                    Remedy::Nothing => Err(fault),
                }
            }
        }
    }

    async fn primary_header(&self) -> Result<F::Page, Fault> {
        let mut primary = PrimaryRead {
            recovery: self,
            reading: Reading::Underway,
        };
        let page = self.0.clone().read_header(PageId::PRIMARY_HEADER).await;
        primary.reading = Reading::Finished;
        page
    }

    fn report_primary(&self, fault: Fault, remedy: Remedy) {
        self.0.platform.host().report(
            Event::new(
                Severity::Warning,
                c"RedwoodRecoveryErrorPrimaryHeaderFailed",
            )
            .because(fault)
            .detail(c"Filename", self.0.settings.path.clone())
            .detail(c"PageID", i64::from(PageId::PRIMARY_HEADER.0))
            .detail(c"TryingBackupHeader", remedy as i64),
        );
    }

    async fn backup_header(&self) -> Result<F::Page, Fault> {
        let reading = self.0.clone().read_header(PageId::BACKUP_HEADER).await;
        reading.map_err(|fault| {
            report_failure(
                self.0.platform.host(),
                fault,
                Event::new(Severity::Warning, c"RedwoodRecoveryErrorBackupHeaderFailed")
                    .detail(c"Filename", self.0.settings.path.clone())
                    .detail(c"PageID", i64::from(PageId::BACKUP_HEADER.0)),
            );
            self.0.platform.excuse_restart(fault)
        })
    }

    fn decode(&self, page: &F::Page) -> Result<CommitHeader, Fault> {
        let host = self.0.platform.host();
        let edition =
            page.read(|bytes| CommitHeader::decode(&bytes[envelope::payload_range(bytes)]))?;
        match edition {
            Edition::Current(header) if header.page_size == 0 => {
                Err(Fault::violated("a pager's pages are not empty"))
            }
            Edition::Current(header) => Ok(*header),
            Edition::Unidentified(identifier) => {
                host.report(
                    Event::error(c"MismatchedFileIdentifier")
                        .detail(c"Expected", i64::from(IDENTIFIER))
                        .detail(c"Read", i64::from(identifier)),
                );
                Err(Fault::violated("the commit header is identified"))
            }
            Edition::Foreign(format) => {
                host.report(
                    Event::new(Severity::Alarm, c"RedwoodRecoveryFailedWrongVersion")
                        .because(faults::UNSUPPORTED_FORMAT)
                        .detail(c"Filename", self.0.settings.path.clone())
                        .detail(c"Version", i64::from(format))
                        .detail(c"ExpectedVersion", i64::from(FORMAT)),
                );
                Err(faults::UNSUPPORTED_FORMAT)
            }
        }
    }

    fn note_mismatch(&self, geometry: Geometry) {
        let settings = &self.0.settings;
        if geometry.page.logical != settings.page_size {
            self.0.platform.host().report(
                Event::new(Severity::Alarm, c"RedwoodPageSizeMismatch")
                    .detail(c"InstanceName", settings.path.clone())
                    .detail(c"ExistingPageSize", geometry.page.logical)
                    .detail(c"DesiredPageSize", settings.page_size),
            );
        }
    }

    async fn replay_remaps(&self) -> Result<(), Fault> {
        let pager = &self.0;
        let remaps = pager.queues().remaps.clone();
        let extents = pager.clone().extents_of(remaps.id()).await?;
        extents
            .into_iter()
            .for_each(|extent| drop(pager.clone().load_extent(extent)));
        let receiver = pager.clone();
        remaps
            .replay(move |remaps| remaps.into_iter().for_each(|remap| receiver.recall(remap)))
            .await
    }
}
