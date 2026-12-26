use crustacean_core::address::{Address, Ip, Origin, Unreadable};

use crate::stop::Stop;

const AUTOMATIC: &str = "auto:";
const ANYWHERE: &str = "0.0.0.0:";
const SAME_AS_PUBLIC: &str = "public";
const MOST: usize = 2;

pub trait Surroundings {
    fn own_ip(&self) -> Result<Ip, String>;
    fn resolve(&self, hostname: &str) -> Option<Address>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Coordinators {
    pub addresses: Vec<Address>,
    pub hostnames: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Doorway {
    pub public: Address,
    pub listened: Address,
}

struct Written<'a> {
    public: &'a str,
    listened: &'a str,
}

fn unreadable(text: &str) -> Stop {
    Stop::misused(format!(
        "ERROR: Could not parse network address `{text}' (specify as IP_ADDRESS:PORT)\n"
    ))
}

fn is_valid(address: &Address) -> bool {
    let is_set = match address.ip {
        Ip::Four(bits) => bits != 0,
        Ip::Six(bytes) => bytes.iter().any(|byte| *byte != 0),
    };
    is_set || address.port != 0
}

impl Coordinators {
    fn agree_with(&self, surroundings: &impl Surroundings, public: &Address) -> bool {
        let agrees = |address: &Address| {
            let is_same = address.ip == public.ip && address.port == public.port;
            !is_same || address.is_encrypted() == public.is_encrypted()
        };
        let mut hostnames = self.hostnames.iter();
        self.addresses.iter().all(agrees)
            && hostnames.all(|name| surroundings.resolve(name).is_none_or(|it| agrees(&it)))
    }
}

impl Written<'_> {
    fn public(&self, surroundings: &impl Surroundings) -> Result<Address, Stop> {
        let text = self.public;
        match text.strip_prefix(AUTOMATIC) {
            None => text.parse().map_err(|Unreadable| unreadable(text)),
            Some(port) => {
                let undetermined = |reason: &str| {
                    Stop::misused(format!(
                        "ERROR: could not determine public address automatically from `{text}': \
                         {reason}\n"
                    ))
                };
                let parsed = format!("{ANYWHERE}{port}").parse::<Address>();
                let parsed =
                    parsed.map_err(|Unreadable| undetermined("Connection string invalid"))?;
                let ip = surroundings.own_ip();
                Ok(Address {
                    ip: ip.map_err(|reason| undetermined(&reason))?,
                    origin: Origin::Literal,
                    ..parsed
                })
            }
        }
    }

    fn listened(&self, public: Address) -> Result<Address, Stop> {
        let text = self.listened;
        let listened = match text {
            SAME_AS_PUBLIC => Ok(public),
            text => text.parse().map_err(|Unreadable| unreadable(text)),
        }?;
        match listened.is_encrypted() == public.is_encrypted() {
            true => Ok(listened),
            false => Err(Stop::refused(format!(
                "ERROR: TLS state of listen address: {text} is not equal to the TLS state of \
                 public address: {}.\n",
                self.public
            ))),
        }
    }

    fn doorway(
        &self,
        surroundings: &impl Surroundings,
        coordinators: &Coordinators,
    ) -> Result<Doorway, Stop> {
        let public = self.public(surroundings)?;
        let public = Some(public).filter(is_valid).ok_or_else(|| {
            let complaint = format!("ERROR: {public} is not a valid IP address\n");
            Stop::refused(complaint)
        })?;
        let listened = self.listened(public)?;
        match coordinators.agree_with(surroundings, &public) {
            true => Ok(Doorway { public, listened }),
            false => Err(Stop::refused(format!(
                "ERROR: TLS state of public address {} does not match in coordinator list.\n",
                self.public
            ))),
        }
    }
}

pub fn doorways(
    surroundings: &impl Surroundings,
    coordinators: &Coordinators,
    public: &[String],
    listened: &[String],
) -> Result<Vec<Doorway>, Stop> {
    let complaint = match (public.len(), listened.len()) {
        (public, listened) if listened > 0 && public != listened => Some(
            "ERROR: Listen addresses (if provided) should be equal to the number of public \
             addresses in order.\n",
        ),
        (public, _) if public > MOST => {
            Some("ERROR: maximum 2 public/listen addresses are allowed\n")
        }
        _ => None,
    };
    complaint.map_or(Ok(()), |complaint| Err(Stop::refused(complaint)))?;
    let listened = listened.iter().map(String::as_str);
    let listened = listened.chain(std::iter::repeat(SAME_AS_PUBLIC));
    let written = public.iter().zip(listened);
    let written = written.map(|(public, listened)| Written { public, listened });
    let doorways = written.map(|written| written.doorway(surroundings, coordinators));
    let doorways = doorways.collect::<Result<Vec<_>, _>>()?;
    match doorways.as_slice() {
        [first, second] if first.public.is_encrypted() == second.public.is_encrypted() => Err(
            Stop::refused("ERROR: only one public address of each TLS state is allowed.\n"),
        ),
        _ => Ok(doorways),
    }
}
