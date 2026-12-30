use std::net::ToSocketAddrs;

use crustacean_core::{
    address::{Address, Contact, ENCRYPTED, Origin},
    hostname::Protection,
};
use crustacean_native_network::cluster::Cluster;

const AUTOMATIC: &str = "auto:";
const PUBLIC: &str = "public";
const MOST_PLACES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seat {
    pub public: Address,
    pub listened: Address,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seats {
    pub primary: Seat,
    pub secondary: Option<Seat>,
}

fn unreadable(text: &str) -> String {
    format!("Could not parse network address `{text}' (specify as IP_ADDRESS:PORT)")
}

fn read(text: &str) -> Result<Address, String> {
    text.parse().map_err(|_| unreadable(text))
}

fn is_same_place(one: &Address, other: &Address) -> bool {
    (one.ip, one.port) == (other.ip, other.port)
}

fn resolved(cluster: &Cluster) -> Vec<Address> {
    let names = cluster.names().iter().filter_map(|name| {
        let place = format!("{}:{}", name.host, name.service);
        let found = place.to_socket_addrs().ok()?.next()?;
        Some(Address {
            flags: match name.protection {
                Protection::Sealed => ENCRYPTED,
                Protection::Plain => 0,
            },
            ip: found.ip().into(),
            port: found.port(),
            origin: Origin::Hostname,
        })
    });
    cluster.addresses().iter().copied().chain(names).collect()
}

fn public(text: &str, cluster: &Cluster) -> Result<Address, String> {
    match text.strip_prefix(AUTOMATIC) {
        None => read(text),
        Some(port) => {
            let any = read(&format!("0.0.0.0:{port}")).map_err(|_| unreadable(text))?;
            let own = cluster.source_ip().ok_or_else(|| {
                format!("could not determine public address automatically from `{text}'")
            })?;
            Ok(Address {
                ip: own.into(),
                origin: Origin::Literal,
                ..any
            })
        }
    }
}

impl Seat {
    fn read(public_text: &str, listened: &str, cluster: &Cluster) -> Result<Self, String> {
        let public = public(public_text, cluster)?;
        let listened_place = match listened {
            PUBLIC => public,
            text => read(text)?,
        };
        let coordinators = resolved(cluster);
        let mut own = coordinators
            .iter()
            .filter(|place| is_same_place(place, &public));
        match (
            listened_place.is_encrypted() == public.is_encrypted(),
            own.all(|place| place.is_encrypted() == public.is_encrypted()),
        ) {
            (false, _) => Err(format!(
                "TLS state of listen address: {listened} is not equal to the TLS state of public \
                 address: {public_text}."
            )),
            (true, false) => Err(format!(
                "TLS state of public address {public_text} does not match in coordinator list."
            )),
            (true, true) => Ok(Self {
                public,
                listened: listened_place,
            }),
        }
    }
}

impl Seats {
    pub fn read(public: &[String], listened: &[String], cluster: &Cluster) -> Result<Self, String> {
        let is_paired = listened.is_empty() || listened.len() == public.len();
        match (is_paired, public.len()) {
            (_, 0) => Err("The -p or --public-address option is required".to_owned()),
            (false, _) => Err(
                "Listen addresses (if provided) should be equal to the number of public addresses \
                 in order."
                    .to_owned(),
            ),
            (true, places) if places > MOST_PLACES => {
                Err("maximum 2 public/listen addresses are allowed".to_owned())
            }
            (true, _) => Ok(()),
        }?;
        let usual = std::iter::repeat(PUBLIC);
        let listened = listened.iter().map(String::as_str).chain(usual);
        let mut seats = public
            .iter()
            .zip(listened)
            .map(|(public, listened)| Seat::read(public, listened, cluster));
        let primary = seats.next().unwrap_or_else(|| Err(unreadable("")))?;
        let secondary = seats.next().transpose()?;
        let is_alike = |other: &Seat| other.public.is_encrypted() == primary.public.is_encrypted();
        match secondary.as_ref().is_some_and(is_alike) {
            true => Err("only one public address of each TLS state is allowed.".to_owned()),
            false => Ok(Self { primary, secondary }),
        }
    }

    pub fn contact(&self) -> Contact {
        Contact {
            primary: self.primary.public,
            secondary: self.secondary.map(|seat| seat.public),
        }
    }

    pub fn all(&self) -> impl Iterator<Item = Seat> {
        [Some(self.primary), self.secondary].into_iter().flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLUSTER: &str = "test:test@127.0.0.1:4500,127.0.0.1:4501:tls";

    fn seats(public: &[&str], listened: &[&str]) -> Result<Seats, String> {
        let [public, listened] =
            [public, listened].map(|texts| texts.iter().map(|text| (*text).to_owned()).collect());
        let (public, listened): (Vec<String>, Vec<String>) = (public, listened);
        Seats::read(&public, &listened, &CLUSTER.parse().unwrap())
    }

    #[test]
    fn a_public_address_is_listened_to_unless_told_otherwise() {
        let plain = seats(&["10.0.0.1:4600"], &[]).unwrap();
        assert_eq!(plain.primary.public, plain.primary.listened);
        let hidden = seats(&["10.0.0.1:4600"], &["0.0.0.0:4700"]).unwrap();
        assert_eq!(hidden.primary.listened, "0.0.0.0:4700".parse().unwrap());
        let both = seats(
            &["1.2.3.4:1", "1.2.3.4:2:tls"],
            &["public", "0.0.0.0:2:tls"],
        )
        .unwrap();
        assert_eq!(both.contact().secondary, "1.2.3.4:2:tls".parse().ok());
        assert_eq!(both.all().count(), 2);
    }

    #[test]
    fn an_automatic_address_faces_the_coordinators() {
        let found = seats(&["auto:4600"], &[]).unwrap();
        assert_eq!(found.primary.public, "127.0.0.1:4600".parse().unwrap());
    }

    #[test]
    fn contradictions_are_refused() {
        let cases: [(&[&str], &[&str], &str); 7] = [
            (&[], &[], "option is required"),
            (&["1.2.3.4:1"], &["public", "public"], "equal to the number"),
            (
                &["1.2.3.4:1", "1.2.3.4:2", "1.2.3.4:3"],
                &[],
                "maximum 2 public/listen",
            ),
            (
                &["1.2.3.4:1", "1.2.3.4:2"],
                &[],
                "one public address of each",
            ),
            (&["1.2.3.4:1"], &["0.0.0.0:1:tls"], "TLS state of listen"),
            (&["127.0.0.1:4501"], &[], "does not match in coordinator"),
            (&["nonsense"], &[], "Could not parse network address"),
        ];
        cases.into_iter().for_each(|(public, listened, expected)| {
            let refused = seats(public, listened).unwrap_err();
            assert!(refused.contains(expected), "{refused}");
        });
    }
}
