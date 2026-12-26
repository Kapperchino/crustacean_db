use std::collections::BTreeMap;

use crustacean_core::address::{Address, Ip, Origin};

use super::{Document, Mismatch, cluster::Fleet, document::Items};

const GIGABYTE: f64 = 1024.0 * 1024.0 * 1024.0;
const UNKNOWN: f64 = -1.0;
const LAST: Address = Address {
    flags: 1,
    ip: Ip::Six([u8::MAX; 16]),
    port: u16::MAX,
    origin: Origin::Literal,
};

pub fn write(out: &mut String, fleet: Fleet<'_>) -> Result<(), Mismatch> {
    let lines = fleet.processes.documents().try_fold(
        BTreeMap::new(),
        |mut lines: BTreeMap<Address, String>, process| {
            let text: String = process.get("address")?.unwrap_or_default();
            match text.parse::<Address>() {
                Ok(address) => {
                    let line = metrics(process, &text, fleet.machines);
                    let line =
                        line.unwrap_or_else(|_| format!("  {text:<22} (no metrics available)"));
                    lines.insert(address, line);
                }
                Err(_) => {
                    let line = format!("  {text:<22} (invalid IP address or port)");
                    lines
                        .entry(LAST)
                        .and_modify(|lines| *lines += &format!("\n{line}"))
                        .or_insert(line);
                }
            }
            Ok(lines)
        },
    )?;
    lines.values().for_each(|line| {
        *out += "\n";
        *out += line;
    });
    Ok(())
}

struct Machine {
    processor: f64,
    sent: f64,
    received: f64,
}

impl Machine {
    const UNKNOWN: Self = Self {
        processor: UNKNOWN,
        sent: UNKNOWN,
        received: UNKNOWN,
    };

    fn of(machine: Document<'_>) -> Result<Self, Mismatch> {
        let processor: Option<Document> = machine.get("cpu")?;
        processor.map_or(Ok(Self::UNKNOWN), |processor| {
            let used = processor.get("logical_core_utilization")?;
            let network: Document = machine.get("network")?.unwrap_or_default();
            Ok(Self {
                processor: used.unwrap_or(UNKNOWN),
                sent: network.get("megabits_sent.hz")?.unwrap_or(UNKNOWN),
                received: network.get("megabits_received.hz")?.unwrap_or(UNKNOWN),
            })
        })
    }
}

fn metrics(
    process: Document<'_>,
    address: &str,
    machines: Document<'_>,
) -> Result<String, Mismatch> {
    let machine = machines.entry(&process.demand::<String>("machine_id")?)?;
    let machine = machine.map_or(Ok(Machine::UNKNOWN), Machine::of)?;
    let resident: Option<i64> = process.get("memory.rss_bytes")?;
    let resident = resident.filter(|resident| *resident != UNKNOWN as i64);
    let processor: Document = process.get("cpu")?.unwrap_or_default();
    let used: Option<f64> = processor.get("usage_cores")?;
    let busy: Option<f64> = process.get("disk.busy")?;
    let available: Option<f64> = process.get("memory.available_bytes")?;
    let shown = |value: Option<f64>, line: fn(f64) -> String| value.map_or(String::new(), line);
    let known = |value: f64| Some(value).filter(|value| *value != UNKNOWN);
    let traffic = known(machine.sent.min(machine.received))
        .map(|_| machine.sent.max(machine.received) / 1000.0);
    let messages: Items = process.get("messages")?.unwrap_or_default();
    let messages = messages
        .each()
        .map(|message| complaint(message?))
        .collect::<Result<String, _>>()?;
    Ok([
        format!("  {address:<22} ("),
        shown(used, |used| format!("{:3.0}% cpu;", used * 100.0)),
        shown(known(machine.processor), |used| {
            format!("{:3.0}% machine;", used * 100.0)
        }),
        shown(traffic, |traffic| format!("{traffic:6.3} Gbps;")),
        shown(busy, |busy| format!("{:3.0}% disk IO;", 100.0 * busy)),
        shown(resident.map(|resident| resident as f64), |resident| {
            format!("{:4.1} GB", resident / GIGABYTE)
        }),
        available.map_or_else(
            || "  )".into(),
            |available| format!(" / {:3.1} GB RAM  )", available / GIGABYTE),
        ),
        messages,
    ]
    .concat())
}

fn complaint(message: Document<'_>) -> Result<String, Mismatch> {
    let description: Option<String> = message.get("description")?;
    description.map_or(Ok(String::new()), |description| {
        Ok(match message.find("type")? {
            Some(_) => format!("\n    Last logged error: {description}"),
            None => format!("\n    {description}"),
        })
    })
}
