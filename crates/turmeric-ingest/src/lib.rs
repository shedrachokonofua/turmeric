//! HTTP ingest for SDK batches. Each accepted batch is verified, capped,
//! skew-corrected and published to NATS JetStream before the browser is acked.

pub mod batch_quota;
pub mod handler;
pub mod normalize;
pub mod pipeline;
pub mod quota;
pub mod replay;
pub mod replay_quota;
pub mod retention;
pub mod sdk_asset;
pub mod serve;
pub mod stream;
pub mod warnings;

#[cfg(test)]
mod test_support;
