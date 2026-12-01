// Shared by several test binaries; each uses only part of it.
#![allow(dead_code)]

use turmeric_control::Control;

/// The control plane supplies the advisory lock the ClickHouse migrator takes,
/// so every ClickHouse migration runs through it. A missing database skips the
/// test unless `TURMERIC_REQUIRE_SERVICES=1` turns that into a failure.
pub async fn migration_control() -> Option<Control> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            return None;
        }
    };
    Some(Control::connect(&url).await.expect("connects control"))
}

/// Where the services this run talks to actually listen, for the probes that
/// try to make ClickHouse reach back to them (`url()`, `s3()`, `postgresql()`,
/// `remote()`, a dictionary with a ClickHouse source). Those probes must target
/// the stack under test, not whatever listens on the default port. Each falls
/// back to the default port of the shared `.services` stack.
#[derive(Clone, Copy)]
pub struct ProbePorts {
    pub clickhouse_http: u16,
    pub clickhouse_native: u16,
    pub s3: u16,
    pub postgres: u16,
}

/// The port in `scheme://[user@]host:port[/path]`, if there is one.
fn port_of(url: &str) -> Option<u16> {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split('/').next()?;
    let host_port = authority.rsplit('@').next()?;
    host_port.rsplit_once(':')?.1.parse().ok()
}

fn port_from(variable: &str, default: u16) -> u16 {
    std::env::var(variable)
        .ok()
        .and_then(|url| port_of(&url))
        .unwrap_or(default)
}

pub fn probe_ports() -> ProbePorts {
    ProbePorts {
        clickhouse_http: port_from("TURMERIC_CLICKHOUSE_URL", 8123),
        clickhouse_native: std::env::var("TURMERIC_CLICKHOUSE_NATIVE_PORT")
            .ok()
            .and_then(|port| port.parse().ok())
            .unwrap_or(9000),
        s3: port_from("TURMERIC_S3_ENDPOINT", 9002),
        postgres: port_from("TURMERIC_DATABASE_URL", 5432),
    }
}
