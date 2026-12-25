use crustacean_core::{
    error::ErrorCode,
    mapper::{Mapper, Shape},
};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{flow::Outcome, memory::Items};

#[repr(C)]
pub struct RawMappedKey {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_mapped_key_receive(mapped: *mut RawMappedKey, key: Items<u8>);
}

fn outcome<T: Into<u64>>(result: Result<T, ErrorCode>) -> Outcome {
    result.map(T::into).map_err(Fault::genuine).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_mapper_shape(mapper: Items<u8>) -> Outcome {
    let mapper = Mapper::try_from(&unsafe { mapper.to_bytes() });
    outcome(mapper.map(|mapper| mapper.shape() == Shape::Range))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_mapper_map(
    mapper: Items<u8>,
    key: Items<u8>,
    value: Items<u8>,
    mapped: *mut RawMappedKey,
) -> Outcome {
    let (key, value) = unsafe { (key.to_bytes(), value.to_bytes()) };
    let found = Mapper::try_from(&unsafe { mapper.to_bytes() })
        .and_then(|mapper| mapper.mapped(&key, &value))
        .map(|key| unsafe { crustacean_mapped_key_receive(mapped, Items::from(key.as_ref())) });
    outcome(found.map(|()| 0_u64))
}
