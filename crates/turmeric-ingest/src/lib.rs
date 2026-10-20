//! HTTP ingest for SDK batches. Each accepted batch is verified, capped,
//! skew-corrected and published to NATS JetStream before the browser is acked.

pub mod normalize;
pub mod pipeline;
pub mod stream;

pub mod handler;
