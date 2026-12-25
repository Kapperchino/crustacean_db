use crustacean_core::version::Versionstamp;

const SUFFIX: usize = size_of::<i32>();

pub fn placeholder(stamped: &[u8]) -> Option<i32> {
    stamped
        .last_chunk::<SUFFIX>()
        .map(|suffix| i32::from_le_bytes(*suffix))
}

pub fn fill(stamped: &mut [u8], stamp: Versionstamp) -> usize {
    match placeholder(stamped) {
        None => stamped.len(),
        Some(offset) => {
            let length = stamped.len() - SUFFIX;
            let target = usize::try_from(offset)
                .ok()
                .and_then(|start| stamped[..length].get_mut(start..start + Versionstamp::LEN));
            if let Some(target) = target {
                target.copy_from_slice(&stamp.to_bytes());
            }
            length
        }
    }
}
