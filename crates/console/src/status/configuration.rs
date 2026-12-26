use super::{Document, Mismatch, document::Items, section};

const COUNTS: [(&str, &str); 6] = [
    ("commit_proxies", "\n  Desired Commit Proxies - "),
    ("grv_proxies", "\n  Desired GRV Proxies    - "),
    ("resolvers", "\n  Desired Resolvers      - "),
    ("logs", "\n  Desired Logs           - "),
    ("remote_logs", "\n  Desired Remote Logs    - "),
    ("log_routers", "\n  Desired Log Routers    - "),
];
const UNKNOWN: &str = "unknown";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Engine {
    OldMemory,
    #[default]
    Current,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Granules {
    Enabled,
    #[default]
    Disabled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub engine: Engine,
    pub granules: Granules,
}

struct Engines {
    redundancy: Option<String>,
    storage: Option<String>,
}

impl Engines {
    fn of(configuration: Document<'_>) -> Result<Self, Mismatch> {
        Ok(Self {
            redundancy: configuration.get("redundancy_mode")?,
            storage: configuration.get("storage_engine")?,
        })
    }

    fn engine(&self) -> Engine {
        match self.storage.as_deref() {
            Some("memory-1") => Engine::OldMemory,
            _ => Engine::Current,
        }
    }
}

fn granules(configuration: Document<'_>) -> Result<Granules, Mismatch> {
    Engines::of(configuration)?;
    configuration.get::<String>("log_engine")?;
    Ok(match configuration.get::<i32>("blob_granules_enabled")? {
        None | Some(0) => Granules::Disabled,
        Some(_) => Granules::Enabled,
    })
}

pub fn write(out: &mut String, cluster: Document<'_>) -> Result<Settings, Mismatch> {
    let primary: Option<String> = cluster.get("active_primary_dc")?;
    let configuration: Document = cluster.get("configuration")?.unwrap_or_default();
    let excluded: Items = configuration.get("excluded_servers")?.unwrap_or_default();
    let settings = Settings {
        engine: Engines::of(configuration)
            .map(|engines| engines.engine())
            .unwrap_or_default(),
        granules: granules(configuration).unwrap_or_default(),
    };
    *out += "\nConfiguration:";
    section(out, "\n  Unable to retrieve configuration status", |out| {
        describe(out, configuration, cluster, excluded.len())?;
        let regions: Option<Items> = configuration.get("regions")?;
        regions.map_or(Ok(()), |regions| {
            *out += "\n  Regions: ";
            regions.documents().try_for_each(|region| {
                *out += &Region::of(region, primary.as_deref())?.described(region)?;
                Ok(())
            })
        })
    });
    Ok(settings)
}

fn describe(
    out: &mut String,
    configuration: Document<'_>,
    cluster: Document<'_>,
    excluded: usize,
) -> Result<(), Mismatch> {
    let engines = Engines::of(configuration)?;
    let text = |path| configuration.get::<String>(path);
    let number = |path| configuration.get::<i32>(path);
    let counted = |count: Option<i32>| count.map_or(UNKNOWN.into(), |count| count.to_string());
    let or_unknown = |name: Option<String>| name.unwrap_or_else(|| UNKNOWN.into());
    *out += &format!(
        "\n  Redundancy mode        - {}\n  Storage engine         - {}\n  Log engine             \
         - {}",
        or_unknown(engines.redundancy),
        or_unknown(engines.storage),
        or_unknown(text("log_engine")?),
    );
    if granules(configuration)? == Granules::Enabled {
        *out += "\n  Blob granules          - enabled";
    }
    *out += &format!(
        "\n  Encryption at-rest     - {}\n  Coordinators           - {}",
        text("encryption_at_rest_mode")?.unwrap_or_else(|| "disabled".into()),
        counted(number("coordinators_count")?),
    );
    if excluded > 0 {
        *out += &format!("\n  Exclusions             - {excluded} (type `exclude' for details)");
    }
    COUNTS.iter().try_for_each(|(path, title)| {
        *out += &labelled(title, number(path)?);
        Ok(())
    })?;
    if let Some(wanted) = number("tss_count")?.filter(|wanted| *wanted > 0) {
        let active = cluster.get::<i32>("active_tss_count")?.unwrap_or_default();
        *out += &format!("\n  TSS                    - {active}/{wanted}");
        *out += &labelled("\n  TSS Storage Engine     - ", text("tss_storage_engine")?);
    }
    *out += "\n  Usable Regions         - ";
    *out += &counted(number("usable_regions")?);
    Ok(())
}

fn labelled(title: &str, value: Option<impl ToString>) -> String {
    value.map_or_else(String::new, |value| format!("{title}{}", value.to_string()))
}

struct Region {
    title: &'static str,
    datacenter: String,
    satellites: Vec<String>,
}

enum Datacenter {
    Main(String),
    Satellite(String),
    Other,
}

impl Datacenter {
    fn of(datacenter: Document<'_>) -> Result<Self, Mismatch> {
        match datacenter.find("satellite")? {
            None => datacenter.demand("id").map(Self::Main),
            Some(_) => match datacenter.demand::<i32>("satellite")? {
                1 => datacenter.demand("id").map(Self::Satellite),
                _ => Ok(Self::Other),
            },
        }
    }
}

impl Region {
    fn of(region: Document<'_>, primary: Option<&str>) -> Result<Self, Mismatch> {
        let datacenters: Items = region.demand("datacenters")?;
        let datacenters = datacenters
            .each()
            .map(|datacenter| Datacenter::of(datacenter?))
            .collect::<Result<Vec<_>, _>>()?;
        let mains = || {
            datacenters
                .iter()
                .filter_map(|datacenter| match datacenter {
                    Datacenter::Main(id) => Some(id),
                    _ => None,
                })
        };
        let title = match primary.map(|primary| mains().any(|id| id == primary)) {
            Some(true) => "Primary",
            Some(false) => "Remote",
            None => "Region",
        };
        Ok(Self {
            title,
            datacenter: mains().next_back().cloned().unwrap_or_default(),
            satellites: datacenters
                .iter()
                .filter_map(|datacenter| match datacenter {
                    Datacenter::Satellite(id) => Some(id.clone()),
                    _ => None,
                })
                .collect(),
        })
    }

    fn described(&self, region: Document<'_>) -> Result<String, Mismatch> {
        let satellites = match self.satellites.is_empty() {
            true => String::new(),
            false => format!(
                "\n        Satellite datacenters         - {}",
                self.satellites.join(", ")
            ),
        };
        let text = |title, path| Ok(labelled(title, region.get::<String>(path)?));
        let number = |title, path| Ok(labelled(title, region.get::<i32>(path)?));
        Ok([
            format!(
                "\n    {} -\n        Datacenter                    - {}",
                self.title, self.datacenter
            ),
            satellites,
            text(
                "\n        Satellite Redundancy Mode     - ",
                "satellite_redundancy_mode",
            )?,
            number(
                "\n        Satellite Anti Quorum         - ",
                "satellite_anti_quorum",
            )?,
            number(
                "\n        Satellite Logs                - ",
                "satellite_logs",
            )?,
            text(
                "\n        Satellite Log Policy          - ",
                "satellite_log_policy",
            )?,
            number(
                "\n        Satellite Log Replicas        - ",
                "satellite_log_replicas",
            )?,
            number(
                "\n        Satellite Usable DCs          - ",
                "satellite_usable_dcs",
            )?,
        ]
        .concat())
    }
}
