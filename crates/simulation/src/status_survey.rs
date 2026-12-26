use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};
use crustacean_status::{
    process::Process,
    reading::{Fields, Unreadable},
    roles::{CommitProxy, GrvProxy, Holder, Storage, Yardstick},
    survey::{Issues, Remarks, Subject, Survey},
};

use crate::{
    memory::{Collector, Items},
    status::{Report, Section, Voice, asked},
};

struct EventAt {
    address: Bytes,
    event: Fields,
}

coded!(EventAt { address, event });

struct MemoryQuestion {
    machine: Option<Bytes>,
    metrics: Fields,
    start: Fields,
}

coded!(MemoryQuestion {
    machine,
    metrics,
    start
});

struct CommitProxyQuestion {
    holder: Holder,
    proxy: CommitProxy,
}

coded!(CommitProxyQuestion { holder, proxy });

struct GrvProxyQuestion {
    holder: Holder,
    proxy: GrvProxy,
}

coded!(GrvProxyQuestion { holder, proxy });

struct LogQuestion {
    holder: Holder,
    event: Fields,
}

coded!(LogQuestion { holder, event });

struct StorageQuestion {
    holder: Holder,
    storage: Storage,
    yardstick: Yardstick,
}

coded!(StorageQuestion {
    holder,
    storage,
    yardstick
});

struct ProcessQuestion {
    place: Bytes,
    name: Bytes,
    machine: Option<Bytes>,
    process: Process,
}

coded!(ProcessQuestion {
    place,
    name,
    machine,
    process
});

enum Finding {
    OpenError(EventAt),
    Memory(MemoryQuestion),
    Holder(Holder),
    Coordinator(Bytes),
    CommitProxy(CommitProxyQuestion),
    GrvProxy(GrvProxyQuestion),
    Log(LogQuestion),
    Storage(StorageQuestion),
    Process(Box<ProcessQuestion>),
}

impl Finding {
    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match i32::read(input)? {
            0 => EventAt::read(input).map(Self::OpenError),
            1 => MemoryQuestion::read(input).map(Self::Memory),
            2 => Holder::read(input).map(Self::Holder),
            3 => Bytes::read(input).map(Self::Coordinator),
            4 => CommitProxyQuestion::read(input).map(Self::CommitProxy),
            5 => GrvProxyQuestion::read(input).map(Self::GrvProxy),
            6 => LogQuestion::read(input).map(Self::Log),
            7 => StorageQuestion::read(input).map(Self::Storage),
            8 => ProcessQuestion::read(input).map(|question| Self::Process(Box::new(question))),
            _ => Err(Fault::violated("the kind of a finding is known")),
        }
    }

    fn enter(self, survey: &mut Survey) -> Result<Remarks, Unreadable> {
        match self {
            Self::OpenError(EventAt { address, event }) => {
                Ok(survey.note_open_error(address, &event))
            }
            Self::Memory(MemoryQuestion {
                machine,
                metrics,
                start,
            }) => Ok(survey.note_memory(machine, &metrics, &start)),
            Self::Holder(holder) => {
                survey.note_holder(holder);
                Ok(Remarks::default())
            }
            Self::Coordinator(address) => {
                survey.note_coordinator(address);
                Ok(Remarks::default())
            }
            Self::CommitProxy(CommitProxyQuestion { holder, proxy }) => {
                survey.note_commit_proxy(holder, &proxy)
            }
            Self::GrvProxy(GrvProxyQuestion { holder, proxy }) => {
                survey.note_grv_proxy(holder, &proxy)
            }
            Self::Log(LogQuestion { holder, event }) => survey.note_log(holder, &event),
            Self::Storage(StorageQuestion {
                holder,
                storage,
                yardstick,
            }) => survey.note_storage(holder, &storage, yardstick),
            Self::Process(question) => {
                let ProcessQuestion {
                    place,
                    name,
                    machine,
                    process,
                } = &*question;
                Ok(survey.note_process(Subject {
                    place,
                    name,
                    machine,
                    process,
                }))
            }
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_survey_open(question: Items<u8>) -> *mut Survey {
    let issues: Vec<Issues> = unsafe { asked(&question) };
    Box::into_raw(Box::new(Survey::new(issues)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_survey_close(survey: *mut Survey) {
    drop(unsafe { Box::from_raw(survey) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_survey_note(
    survey: *mut Survey,
    question: Items<u8>,
    loud: i32,
    receiver: Collector<Items<u8>>,
) {
    let (survey, mut question) = unsafe { (&mut *survey, question.to_bytes()) };
    let finding = Finding::read(&mut question).expect("the finding is complete");
    let (remarks, code) = match finding.enter(survey) {
        Ok(remarks) => (remarks, ErrorCode::SUCCESS),
        Err(unreadable) => {
            let code = unreadable.code();
            let notices: Vec<_> = unreadable.into_notice().into_iter().collect();
            (Remarks::from(notices), code)
        }
    };
    Voice::from(loud).report(remarks.notices);
    Report {
        parts: Vec::new(),
        number: 0,
        code: code.0,
        reason: Bytes::from_static(remarks.reason.unwrap_or_default().as_bytes()),
    }
    .deliver(&receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_survey_processes(
    survey: *const Survey,
    receiver: Collector<Items<u8>>,
) {
    Section::from(unsafe { &*survey }.processes().body()).deliver(&receiver);
}
