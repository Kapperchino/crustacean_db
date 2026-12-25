use crustacean_runtime::coded;

use crate::{
    json::Object,
    reading::{Fields, Unreadable},
};

const NEARLY: f64 = 0.8;

struct Reason {
    name: &'static str,
    description: &'static str,
}

const REASONS: [Reason; 14] = [
    Reason {
        name: "workload",
        description: "Workload or read performance.",
    },
    Reason {
        name: "storage_server_write_queue_size",
        description: "Storage server performance (storage queue).",
    },
    Reason {
        name: "storage_server_write_bandwidth_mvcc",
        description: "Storage server MVCC memory.",
    },
    Reason {
        name: "storage_server_readable_behind",
        description: "Storage server version falling behind.",
    },
    Reason {
        name: "log_server_mvcc_write_bandwidth",
        description: "Log server MVCC memory.",
    },
    Reason {
        name: "log_server_write_queue",
        description: "Storage server performance (log queue).",
    },
    Reason {
        name: "storage_server_min_free_space",
        description: "Storage server running out of space (approaching 100MB limit).",
    },
    Reason {
        name: "storage_server_min_free_space_ratio",
        description: "Storage server running out of space (approaching 5% limit).",
    },
    Reason {
        name: "log_server_min_free_space",
        description: "Log server running out of space (approaching 100MB limit).",
    },
    Reason {
        name: "log_server_min_free_space_ratio",
        description: "Log server running out of space (approaching 5% limit).",
    },
    Reason {
        name: "storage_server_durability_lag",
        description: "Storage server durable version falling behind.",
    },
    Reason {
        name: "storage_server_list_fetch_failed",
        description: "Unable to fetch storage server list.",
    },
    Reason {
        name: "blob_worker_lag",
        description: "Blob worker granule version falling behind.",
    },
    Reason {
        name: "blob_worker_missing",
        description: "No blob workers are reporting metrics.",
    },
];

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pace {
    pub released: f64,
    pub limit: f64,
}

coded!(Pace { released, limit });

enum Saturation {
    Unsaturated,
    Limited(&'static Reason),
    Unexplained,
}

impl Pace {
    fn saturation(self, reason: i32) -> Saturation {
        match self.released > self.limit * NEARLY {
            false => Saturation::Unsaturated,
            true => usize::try_from(reason)
                .ok()
                .and_then(|reason| REASONS.get(reason))
                .map_or(Saturation::Unexplained, Saturation::Limited),
        }
    }

    pub fn limited_by(self, ratekeeper: &Fields) -> Result<Object, Unreadable> {
        let reason = ratekeeper.number::<i32>("Reason")?;
        Ok(match self.saturation(reason) {
            Saturation::Unexplained => Object::default(),
            Saturation::Unsaturated => Object::message(
                "workload",
                "The database is not being saturated by the workload.",
            )
            .with("reason_id", reason),
            Saturation::Limited(Reason { name, description }) => {
                let server = ratekeeper.text("ReasonServerID")?;
                Object::message(name, description)
                    .with_some("reason_server_id", (!server.is_empty()).then_some(server))
                    .with("reason_id", reason)
            }
        })
    }
}
