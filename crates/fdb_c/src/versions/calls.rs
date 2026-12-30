use std::{cell::RefCell, collections::HashMap, ffi::c_void, ptr, sync::Arc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::{
    clients::Client, exports::Api, future::FdbFuture, network::post, seats::issue,
    versions::relay::Inner,
};

thread_local! {
    static CALLS: RefCell<HashMap<u64, Promise<()>>> = RefCell::default();
}

struct Call {
    number: u64,
    arrived: Promised<()>,
}

impl Drop for Call {
    fn drop(&mut self) {
        let left = CALLS.with_borrow_mut(|calls| calls.remove(&self.number));
        drop(left);
    }
}

fn settle(number: u64) {
    let call = CALLS.with_borrow_mut(|calls| calls.remove(&number));
    call.into_iter().for_each(|call| call.settle(Ok(())));
}

unsafe extern "C" fn arrived(_: *mut FdbFuture, parameter: *mut c_void) {
    let number = parameter as usize as u64;
    post(move || settle(number));
}

impl Call {
    fn to(inner: &Inner) -> Result<Self, Fault> {
        let (number, promise) = (issue(), Promise::default());
        let call = Self {
            number,
            arrived: promise.promised(),
        };
        CALLS.with_borrow_mut(|calls| calls.insert(number, promise));
        let parameter = ptr::without_provenance_mut(number as usize);
        inner.listen(arrived, parameter).map_err(Fault::genuine)?;
        Ok(call)
    }
}

pub async fn called(inner: Inner) -> Result<Inner, Fault> {
    let call = Call::to(&inner)?;
    call.arrived.clone().await?;
    inner.error().map_err(Fault::genuine)?;
    Ok(inner)
}

pub async fn asked<T: Default>(
    client: &Arc<Client>,
    call: impl FnOnce(&Api) -> Option<*mut FdbFuture>,
    read: impl FnOnce(&Api, *mut FdbFuture, *mut T) -> Option<i32>,
) -> Result<T, Fault> {
    let inner = Inner::of(client, call).map_err(Fault::genuine)?;
    let inner = called(inner).await?;
    let mut found = T::default();
    let place = &raw mut found;
    match inner.look(|api, future| read(api, future, place)) {
        0 => Ok(found),
        error => Err(Fault::genuine(ErrorCode(error))),
    }
}
