use std::future::Future;

use crustacean_core::error::ErrorCode;
use tokio::sync::watch;

pub struct Fate(watch::Sender<Option<ErrorCode>>);

impl Default for Fate {
    fn default() -> Self {
        Self(watch::Sender::new(None))
    }
}

impl Fate {
    pub fn verdict(&self) -> Result<(), ErrorCode> {
        self.0.borrow().map_or(Ok(()), Err)
    }

    pub fn seal(&self, reason: ErrorCode) {
        self.0.send_if_modified(|fate| {
            let undecided = fate.is_none();
            *fate = fate.or(Some(reason));
            undecided
        });
    }

    pub fn watch(&self) -> impl Future<Output = ErrorCode> + Send + use<> {
        let mut fate = self.0.subscribe();
        async move {
            fate.wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|fate| *fate)
                .unwrap_or(ErrorCode::TRANSACTION_CANCELLED)
        }
    }

    pub async fn guard<T>(
        &self,
        operation: impl Future<Output = Result<T, ErrorCode>>,
    ) -> Result<T, ErrorCode> {
        tokio::select! {
            biased;
            reason = self.watch() => Err(reason),
            result = operation => result,
        }
    }

    pub async fn race<T>(
        &self,
        operation: impl Future<Output = Result<T, ErrorCode>>,
    ) -> Result<T, ErrorCode> {
        tokio::select! {
            biased;
            result = operation => result,
            reason = self.watch() => Err(reason),
        }
    }
}
