use std::{
    ffi::{CStr, c_void},
    mem::MaybeUninit,
    net::IpAddr,
    process,
    time::{SystemTime, UNIX_EPOCH},
};

use crustacean_core::address::{Address, Ip, Origin};
use crustacean_native_network::cluster::Cluster;
use crustacean_runtime::event::Event;

pub const RELEASE: &str = "7.3.63";
pub const PACKAGE: &str = "7.3";
pub const PORTED_FROM: &str = "5140696da2df47c143ae74c0f4207b65d0d94876";
pub const API_VERSION: i32 = 730;
pub const DESCRIPTION: &str = "ClientDescription";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rank {
    Primary,
    External,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Client {
    pub rank: Rank,
    pub api_version: i32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Image {
    pub path: String,
    pub offset: usize,
}

impl Image {
    pub fn own() -> Self {
        let mut place = MaybeUninit::<libc::Dl_info>::zeroed();
        let found = unsafe { libc::dladdr(Self::own as *const c_void, place.as_mut_ptr()) };
        let place = unsafe { place.assume_init() };
        match found == 0 || place.dli_fname.is_null() {
            true => Self::default(),
            false => Self {
                path: unsafe { CStr::from_ptr(place.dli_fname) }
                    .to_string_lossy()
                    .into_owned(),
                offset: place.dli_fbase as usize,
            },
        }
    }
}

pub fn unix_seconds() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_secs() as i64
}

impl Client {
    pub fn description(&self) -> String {
        let rank = match self.rank {
            Rank::Primary => "primary",
            Rank::External => "external",
        };
        format!("{rank}-{RELEASE}-{}", fastrand::u64(..))
    }

    pub fn started(&self) -> Event {
        let Image { path, offset } = Image::own();
        Event::info(c"ClientStart")
            .detail(c"SourceVersion", PORTED_FROM)
            .detail(c"Version", RELEASE)
            .detail(c"PackageName", PACKAGE)
            .detail(c"ActualTime", unix_seconds())
            .detail(c"ApiVersion", i64::from(self.api_version))
            .detail(c"ClientLibrary", path)
            .detail(c"ImageOffset", format!("{offset:#x}"))
            .detail(c"Primary", i64::from(self.rank == Rank::Primary))
            .tracked("ClientStart".to_owned())
    }
}

pub fn own_address(cluster: &Cluster) -> Address {
    Address {
        flags: 0,
        ip: match cluster.source_ip() {
            Some(IpAddr::V4(ip)) => Ip::Four(ip.to_bits()),
            Some(IpAddr::V6(ip)) => Ip::Six(ip.octets()),
            None => Ip::Four(0),
        },
        port: process::id() as u16,
        origin: Origin::Literal,
    }
}

#[cfg(test)]
mod tests {
    use crustacean_native_network::cluster::Coordinator;

    use super::*;

    #[test]
    fn a_client_is_known_by_its_machine_and_its_process() {
        let cluster = Cluster::found(
            "town:hall".into(),
            vec![Coordinator::Address("127.0.0.1:4500".parse().unwrap())],
        );
        let address = own_address(&cluster);
        assert_eq!(address.ip, Ip::Four(0x7f00_0001));
        assert_eq!(address.port, process::id() as u16);
    }

    #[test]
    fn a_program_knows_its_own_file() {
        let image = Image::own();
        let own = std::env::current_exe().unwrap();
        assert_eq!(
            std::path::Path::new(&image.path).file_name(),
            own.file_name()
        );
        assert!(image.offset > 0);
    }
}
