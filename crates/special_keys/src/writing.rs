use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple::printable};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    atlas::{Atlas, Module, Tenancy},
    draft::Draft,
    reading::Reader,
    refusal::REFUSED,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    Granted,
    Withheld,
}

pub trait Writer: Module + PartialEq {
    fn commit(&self) -> Operation<Option<Bytes>>;
}

pub enum Attempt {
    Set { key: Bytes, value: Bytes },
    ClearKey(Bytes),
    ClearRange(KeyRange),
}

impl Attempt {
    fn complaint(&self, code: ErrorCode) -> Option<Event> {
        let event = |kind| Event::new(Severity::Debug, kind).unnamed();
        match (self, code) {
            (Self::Set { key, value }, ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND) => Some(
                event(c"SpecialKeySpaceNoWriteModuleFound")
                    .detail(c"Key", key)
                    .detail(c"Value", value),
            ),
            (Self::ClearRange(range), ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND) => {
                Some(event(c"SpecialKeySpaceNoWriteModuleFound").detail(c"Range", range))
            }
            (Self::ClearRange(range), ErrorCode::SPECIAL_KEYS_CROSS_MODULE_CLEAR) => {
                Some(event(c"SpecialKeySpaceCrossModuleClear").detail(c"Range", range))
            }
            _ => None,
        }
    }
}

fn demand_access(module: &impl Module, reader: Reader) -> Result<(), ErrorCode> {
    match (reader, module.tenancy()) {
        (Reader::Tenant, Tenancy::Refused) => Err(ErrorCode::ILLEGAL_TENANT_ACCESS),
        (Reader::Cluster, _) | (_, Tenancy::Supported) => Ok(()),
    }
}

pub struct Writing<M> {
    pub atlas: Atlas<M>,
    pub reader: Reader,
    pub permission: Permission,
}

impl<M: Writer> Writing<M> {
    fn permit(&self) -> Result<(), ErrorCode> {
        match self.permission {
            Permission::Granted => Ok(()),
            Permission::Withheld => Err(ErrorCode::SPECIAL_KEYS_WRITE_DISABLED),
        }
    }

    fn writable(&self, module: Option<M>) -> Result<M, ErrorCode> {
        let module = module.ok_or(ErrorCode::SPECIAL_KEYS_NO_WRITE_MODULE_FOUND)?;
        demand_access(&module, self.reader)?;
        Ok(module)
    }

    pub fn at(&self, key: &Bytes) -> Result<M, ErrorCode> {
        self.permit()?;
        self.writable(self.atlas.module_at(key))
    }

    pub fn over(&self, range: &KeyRange) -> Result<Option<M>, ErrorCode> {
        self.permit()?;
        match range.is_empty() {
            true => Ok(None),
            false => {
                let first = self.atlas.module_at(range.begin());
                match first == self.atlas.module_before(range.end()) {
                    true => self.writable(first).map(Some),
                    false => Err(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_CLEAR),
                }
            }
        }
    }

    pub fn sought(&self, attempt: &Attempt, host: &impl Host) -> Result<Option<M>, ErrorCode> {
        match attempt {
            Attempt::Set { key, .. } | Attempt::ClearKey(key) => self.at(key).map(Some),
            Attempt::ClearRange(range) => self.over(range),
        }
        .inspect_err(|code| {
            attempt
                .complaint(*code)
                .into_iter()
                .for_each(|event| host.report(event));
        })
    }

    fn concerned(&self, drafts: &[Draft]) -> Vec<M> {
        drafts
            .iter()
            .filter(|draft| draft.change.is_some())
            .filter_map(|draft| self.atlas.module_at(draft.range.begin()))
            .fold(Vec::new(), |concerned, module| {
                let fresh = (!concerned.contains(&module)).then_some(module);
                concerned.into_iter().chain(fresh).collect()
            })
    }

    pub async fn commit(
        self,
        host: impl Host,
        drafts: Vec<Draft>,
        complain: impl Fn(&[u8]),
    ) -> Result<(), Fault> {
        let concerned = self.concerned(&drafts);
        concerned
            .iter()
            .try_for_each(|module| demand_access(module, self.reader))
            .map_err(Fault::genuine)?;
        for module in concerned {
            match module.commit().await? {
                None => Ok(()),
                Some(refusal) => {
                    complain(&refusal);
                    let kind = c"SpecialKeySpaceManagementAPIError";
                    let event = Event::new(Severity::Debug, kind).by(Reporter::Nobody);
                    host.mention(event, |event| {
                        let range = module.range();
                        let [begin, end] = [range.begin(), range.end()].map(|key| printable(key));
                        event
                            .detail(c"Reason", &refusal[..])
                            .detail(c"Range", format!("{{ begin={begin}  end={end} }}"))
                    });
                    Err(REFUSED)
                }
            }?;
        }
        Ok(())
    }
}
