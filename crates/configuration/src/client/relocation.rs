use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation};

pub trait Address: 'static {
    fn connection(&self) -> Bytes;
    fn leader_changed(&self) -> Operation<()>;
}

pub async fn relocated(address: impl Address) -> Result<(), Fault> {
    let first = address.connection();
    let mut current = first.clone();
    while current == first {
        address.leader_changed().await?;
        current = address.connection();
    }
    Ok(())
}
