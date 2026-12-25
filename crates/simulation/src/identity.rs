use crustacean_coordination::identity::Identity;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawIdentity {
    first: u64,
    second: u64,
}

impl From<RawIdentity> for Identity {
    fn from(identity: RawIdentity) -> Self {
        Self {
            first: identity.first,
            second: identity.second,
        }
    }
}

impl From<Identity> for RawIdentity {
    fn from(identity: Identity) -> Self {
        Self {
            first: identity.first,
            second: identity.second,
        }
    }
}
