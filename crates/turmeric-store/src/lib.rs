//! ClickHouse storage for SDK event batches: the schema migration, the batch
//! insert that is safe to repeat, and the JetStream writer that drives it.

pub mod capture;
pub mod definitions;
pub mod identity;
pub mod insert;
pub mod migrate;
pub mod replay;
pub mod quota;
pub mod symbolicate;
pub mod usage;
pub mod warnings;
pub mod writer;

pub use insert::insert_batch;
pub use migrate::migrate;

/// A client for ClickHouse's HTTP interface, such as `http://127.0.0.1:8123`.
pub fn client(url: &str, user: &str, password: &str) -> clickhouse::Client {
    clickhouse::Client::default()
        .with_url(url)
        .with_user(user)
        .with_password(password)
}
