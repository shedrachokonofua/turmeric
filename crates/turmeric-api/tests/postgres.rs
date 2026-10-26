//! Postgres reachability for the control plane. The throwaway server is the
//! one `.services` starts in CI and `deploy/dev/compose.yaml` starts for dev.
//!
//! This is a transport probe only, not a query: M4-02 replaces it with sqlx
//! tests once the control-plane schema exists.
//!
//! Without `TURMERIC_DATABASE_URL` the test prints a skip notice and returns.
//! With `TURMERIC_REQUIRE_SERVICES=1` it panics instead, so CI cannot pass by
//! skipping.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use url::Url;

fn database_url() -> Option<String> {
    match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            None
        }
    }
}

/// Postgres answers an SSLRequest with one byte: `S` when TLS is available,
/// `N` when it is not. Any other byte, a closed connection or a timeout means
/// the port is not serving Postgres.
#[test]
fn postgres_answers_an_ssl_request() {
    let Some(url) = database_url() else { return };
    let url = Url::parse(&url).expect("TURMERIC_DATABASE_URL is a URL");
    assert_eq!(url.scheme(), "postgres", "TURMERIC_DATABASE_URL scheme");
    let addresses = url
        .socket_addrs(|| Some(5432))
        .expect("resolve TURMERIC_DATABASE_URL");
    assert!(
        !addresses.is_empty(),
        "TURMERIC_DATABASE_URL has an address"
    );

    let mut last_error = None;
    let mut stream = None;
    for address in addresses {
        match TcpStream::connect_timeout(&address, Duration::from_secs(5)) {
            Ok(connected) => {
                stream = Some(connected);
                break;
            }
            Err(error) => last_error = Some(error),
        }
    }
    let mut stream = stream.unwrap_or_else(|| {
        panic!(
            "connect to TURMERIC_DATABASE_URL: {}",
            last_error.expect("at least one address")
        )
    });
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("write timeout");

    // int32 length 8, int32 SSLRequest code 80877103.
    stream
        .write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
        .expect("send SSLRequest");
    let mut response = [0u8; 1];
    stream
        .read_exact(&mut response)
        .expect("read SSLRequest response");
    assert!(
        matches!(response[0], b'N' | b'S'),
        "unexpected SSLRequest response: {}",
        response[0]
    );
}
