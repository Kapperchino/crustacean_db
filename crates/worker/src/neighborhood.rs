use std::iter::once;

use crustacean_core::{
    address::{Address, Contact, Servers},
    tag::Locality,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Home {
    MasterDataCenter,
    Elsewhere,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Local,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Site {
    pub home: Home,
    pub reach: Reach,
    pub locality: Locality,
}

pub trait Abode {
    fn contact(&self) -> Contact;
}

impl Abode for Contact {
    fn contact(&self) -> Contact {
        *self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resident<A> {
    Master(A),
    Proxy(A),
    Resolver(A),
    Singleton(A),
    Log(A, Site),
    Router(A, Site),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quarter {
    Primary,
    Satellite,
    Remote,
    RemoteRouters,
}

impl<A: Abode> Resident<A> {
    pub fn lives_in(&self, quarter: Quarter) -> bool {
        match (quarter, self) {
            (
                Quarter::Primary,
                Self::Master(_) | Self::Proxy(_) | Self::Resolver(_) | Self::Singleton(_),
            ) => true,
            (Quarter::Primary, Self::Log(_, site)) => site.home == Home::MasterDataCenter,
            (Quarter::Satellite, Self::Log(_, site)) => {
                (site.reach, site.locality) == (Reach::Local, Locality::SATELLITE)
            }
            (Quarter::Remote, Self::Log(_, site) | Self::Router(_, site)) => {
                site.reach == Reach::Remote && site.locality != Locality::SATELLITE
            }
            (Quarter::RemoteRouters, Self::Router(_, site)) => site.reach == Reach::Remote,
            _ => false,
        }
    }

    fn addresses(&self) -> impl Iterator<Item = Address> + use<A> {
        let contact = match self {
            Self::Resolver(abode) | Self::Singleton(abode) => Contact {
                secondary: None,
                ..abode.contact()
            },
            Self::Master(abode)
            | Self::Proxy(abode)
            | Self::Log(abode, _)
            | Self::Router(abode, _) => abode.contact(),
        };
        once(contact.primary).chain(contact.secondary)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Neighborhood {
    primary: Servers,
    satellite: Servers,
    remote: Servers,
    remote_routers: Servers,
}

pub fn anyone_at<A: Abode>(
    address: &Address,
    quarter: Quarter,
    residents: impl IntoIterator<Item = Resident<A>>,
) -> bool {
    residents
        .into_iter()
        .filter(|resident| resident.lives_in(quarter))
        .flat_map(|resident| resident.addresses())
        .any(|known| known == *address)
}

impl<A: Abode> FromIterator<Resident<A>> for Neighborhood {
    fn from_iter<I: IntoIterator<Item = Resident<A>>>(residents: I) -> Self {
        let housed: Vec<(Resident<A>, Vec<Address>)> = residents
            .into_iter()
            .map(|resident| {
                let addresses = resident.addresses().collect();
                (resident, addresses)
            })
            .collect();
        let inhabitants = |quarter| {
            housed
                .iter()
                .filter(|(resident, _)| resident.lives_in(quarter))
                .flat_map(|(_, addresses)| addresses.iter().copied())
                .collect()
        };
        Self {
            primary: inhabitants(Quarter::Primary),
            satellite: inhabitants(Quarter::Satellite),
            remote: inhabitants(Quarter::Remote),
            remote_routers: inhabitants(Quarter::RemoteRouters),
        }
    }
}

impl Neighborhood {
    pub fn holds(&self, quarter: Quarter, address: &Address) -> bool {
        let inhabitants = match quarter {
            Quarter::Primary => &self.primary,
            Quarter::Satellite => &self.satellite,
            Quarter::Remote => &self.remote,
            Quarter::RemoteRouters => &self.remote_routers,
        };
        inhabitants.contains(address)
    }

    pub fn location(&self, worker: &Contact) -> Location {
        let addresses = || once(worker.primary).chain(worker.secondary);
        let within = |quarter| addresses().any(|address| self.holds(quarter, &address));
        [
            (Quarter::Primary, Location::Primary),
            (Quarter::Remote, Location::Remote),
            (Quarter::Satellite, Location::Satellite),
        ]
        .into_iter()
        .find(|(quarter, _)| within(*quarter))
        .map_or(Location::Outside, |(_, location)| location)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Location {
    Outside,
    Primary,
    Satellite,
    Remote,
}
