use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{TryFutureExt, future::select};

pub trait Correspondent {
    type Reply;
    fn ask(&self) -> Operation<Self::Reply>;
    fn change(&self) -> Operation<()>;
}

pub async fn answered<C: Correspondent>(correspondent: &C) -> Result<C::Reply, Fault> {
    let mut reply = attempt(correspondent).await?;
    while reply.is_none() {
        reply = attempt(correspondent).await?;
    }
    reply.ok_or_else(|| Fault::violated("the correspondence ends with a reply"))
}

async fn attempt<C: Correspondent>(correspondent: &C) -> Result<Option<C::Reply>, Fault> {
    let reply = correspondent.ask().map_ok(Some);
    let change = correspondent.change().map_ok(|()| None);
    select(reply, change).await.factor_first().0
}
