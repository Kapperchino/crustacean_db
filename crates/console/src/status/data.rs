use super::{Document, Mismatch, document::Items, section};

const TERABYTE: f64 = 1e12;
const GIGABYTE: f64 = 1e9;
const MEGABYTE: f64 = 1e6;

pub fn write(out: &mut String, cluster: Document<'_>) -> Result<(), Mismatch> {
    let data: Document = cluster.get("data")?.unwrap_or_default();
    *out += "\n\nData:";
    section(out, "\n  Unable to retrieve data status", |out| {
        describe(out, data)
    });
    let mut wiggle = String::new();
    if describe_wiggle(&mut wiggle, cluster).is_err() {
        wiggle += "\n  Unable to retrieve storage wiggler status";
    }
    if !wiggle.is_empty() {
        *out += "\n\nStorage wiggle:";
        *out += &wiggle;
    }
    *out += "\n\nOperating space:";
    let space = space(data).unwrap_or_default();
    *out += match space.is_empty() {
        true => "\n  Unable to retrieve operating space status",
        false => &space,
    };
    Ok(())
}

fn describe(out: &mut String, data: Document<'_>) -> Result<(), Mismatch> {
    let state: Document = data.get("state")?.unwrap_or_default();
    let name: String = state.get("name")?.unwrap_or_default();
    let description: String = state.get("description")?.unwrap_or_default();
    let healthy = state.get::<bool>("healthy")?;
    let titled = |title: &str| match description.is_empty() {
        true => title.into(),
        false => format!("{title}: {description}"),
    };
    *out += "\n  Replication health     - ";
    *out += &match (healthy, &*name, &*description) {
        (Some(true), _, "") => "Healthy".into(),
        (Some(true), _, description) => format!("Healthy ({description})"),
        (_, "missing_data", _) => titled("UNHEALTHY"),
        (_, "healing", _) => titled("HEALING"),
        (_, _, "") => "unknown".into(),
        (_, _, description) => description.into(),
    };
    *out += &match (data.get::<Document>("moving_data")?, &*name) {
        (Some(moving), _) => describe_movement(moving)?,
        (None, "initializing") => "\n  Moving data            - unknown (initializing)".into(),
        (None, _) => "\n  Moving data            - unknown".into(),
    };
    let size = |path| {
        let bytes: Option<i64> = data.get(path)?;
        Ok(bytes.map_or_else(|| "unknown".into(), |bytes| amount(bytes as f64)))
    };
    *out += &format!(
        "\n  Sum of key-value sizes - {}\n  Disk space used        - {}",
        size("total_kv_size_bytes")?,
        size("total_disk_used_bytes")?,
    );
    Ok(())
}

fn describe_movement(moving: Document<'_>) -> Result<String, Mismatch> {
    let queued: Option<f64> = moving.get("in_queue_bytes")?;
    let moved = queued.map(|queued| {
        let flying: Option<f64> = moving.get("in_flight_bytes")?;
        Ok(flying.map(|flying| queued + flying))
    });
    Ok(moved
        .transpose()?
        .flatten()
        .map_or_else(String::new, |bytes| {
            format!("\n  Moving data            - {:.3} GB", bytes / GIGABYTE)
        }))
}

fn amount(bytes: f64) -> String {
    match bytes {
        TERABYTE.. => format!("{:.3} TB", bytes / TERABYTE),
        GIGABYTE.. => format!("{:.3} GB", bytes / GIGABYTE),
        _ => format!("{} MB", (bytes / MEGABYTE).round() as i32),
    }
}

fn describe_wiggle(out: &mut String, cluster: Document<'_>) -> Result<(), Mismatch> {
    let wiggler: Option<Document> = cluster.get("storage_wiggler")?;
    wiggler.map_or(Ok(()), |wiggler| {
        let addresses: Option<Items> = match wiggler.find("wiggle_server_addresses")? {
            None => None,
            Some(_) => {
                *out += "\n  Wiggle server addresses-";
                wiggler.get("wiggle_server_addresses")?
            }
        };
        let addresses = addresses.unwrap_or_default();
        addresses.each::<String>().try_for_each(|address| {
            *out += &format!(" {}", address?);
            Ok(())
        })?;
        *out += &format!("\n  Wiggle server count    - {}", addresses.len());
        Ok(())
    })
}

fn space(data: Document<'_>) -> Result<String, Mismatch> {
    let line = |title: &str, path| {
        let bytes: Option<i64> = data.get(path)?;
        Ok(bytes.map_or_else(String::new, |bytes| {
            let free = (bytes as f64 / GIGABYTE).max(0.0);
            format!("{title}{free:.1} GB free on most full server")
        }))
    };
    let storage = line(
        "\n  Storage server         - ",
        "least_operating_space_bytes_storage_server",
    )?;
    let log = line(
        "\n  Log server             - ",
        "least_operating_space_bytes_log_server",
    )?;
    Ok(storage + &log)
}
