use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{lazy, select},
};

pub fn first<T>(
    favoured: impl Future<Output = T> + Unpin,
    other: impl Future<Output = T> + Unpin,
) -> impl Future<Output = T> + Unpin {
    select(favoured, other).map(|winner| winner.factor_first().0)
}

pub fn lazily<T>(
    begin: impl FnOnce() -> Operation<T>,
) -> impl Future<Output = Result<T, Fault>> + Unpin {
    lazy(|_| begin()).flatten()
}
