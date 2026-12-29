use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use super::task::{KIND, Task};
use crate::trace::{Printable, unsigned};

pub const UNSUPPORTED: Fault = Fault::genuine(ErrorCode(2381));

pub async fn refuse<H: Host>(host: H, task: impl Task) -> Result<(), Fault> {
    let explanation = "written before version 6.3, abort it with the version that wrote it";
    host.report(
        unsigned(Severity::Error, c"RetiredBackupTask")
            .detail(c"TaskUID", Printable(&task.key()).to_string())
            .detail(c"TaskType", Printable(&task.demand(KIND)).to_string())
            .detail(c"Explanation", explanation),
    );
    Err(UNSUPPORTED)
}
