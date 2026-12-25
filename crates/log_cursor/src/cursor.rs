use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::priority::Priority;

use crate::{
    launched::Launched,
    message::Message,
    network::Identity,
    position::{LogVersion, Position},
    reader::{Known, Protocol},
};

pub type Shared<P> = Rc<dyn Cursor<P>>;

pub trait Cursor<P> {
    fn position(&self) -> Position;
    fn message(&self) -> Option<Message<P>>;
    fn protocol(&self) -> Protocol;
    fn set_protocol(&self, protocol: Protocol);
    fn advance(&self);
    fn advance_to(&self, target: LogVersion);
    fn more(&self, priority: Priority) -> Launched<()>;
    fn failure(&self) -> Launched<()>;
    fn is_active(&self) -> bool;
    fn is_exhausted(&self) -> bool;
    fn popped(&self) -> Version;
    fn known(&self) -> Known;
    fn preferred_server(&self) -> Option<Identity>;
    fn current_server(&self) -> Option<Identity>;
    fn snapshot(&self) -> Shared<P>;
    fn release(&self) {}
}
