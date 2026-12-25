use std::rc::Rc;

use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Host};

use crate::{
    ids::{PageId, QueueId},
    page::Page,
};

pub trait Space: 'static {
    type Host: Host;
    type Page: Page;

    fn host(&self) -> &Self::Host;
    fn pages_per_extent(&self) -> u32;
    fn failure(&self) -> Eventual<()>;
    fn blank(&self) -> Self::Page;
    fn store(self: Rc<Self>, id: PageId, page: &Self::Page);
    fn load(self: Rc<Self>, id: PageId) -> Eventual<Self::Page>;
    fn load_extent(self: Rc<Self>, id: PageId) -> Eventual<Self::Page>;
    fn leave_extent(&self);
    fn page_of_extent(&self, extent: &Self::Page, place: usize) -> Result<Self::Page, Fault>;
    fn condemn(&self, id: PageId, fault: Fault) -> Fault;
    fn allocate(self: Rc<Self>) -> Eventual<PageId>;
    fn allocate_extent(self: Rc<Self>, queue: QueueId) -> Eventual<PageId>;
    fn recycle(self: Rc<Self>, id: PageId);
    fn recycle_extent(self: Rc<Self>, id: PageId);
}
