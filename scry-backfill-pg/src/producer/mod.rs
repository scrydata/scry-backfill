//! HTTP producer client for streaming batches to the test receiver.
//!
//! This module provides a streaming HTTP/2 client that sends `DatabaseEventBatch`
//! payloads to the test receiver over long-lived connections.
//!
//! # Example
//!
//! ```text
//! use scry_backfill_pg::producer::{StreamProducer, ProducerConfig};
//! use scry_protocol::database_event::DatabaseEventBatch;
//!
//! let config = ProducerConfig::new("http://localhost:8080");
//! let mut producer = StreamProducer::new(config)?;
//!
//! // Connect and get a stream handle
//! let mut stream = producer.connect().await?;
//!
//! // Send batches
//! let ack = producer.send_batch(&mut stream, &batch).await?;
//! println!("Batch {} accepted with {} events", ack.batch_seq, ack.events);
//!
//! // Close when done
//! producer.close(stream).await?;
//! ```

mod stream;

pub use stream::{ProducerConfig, ProducerStream, StreamProducer, BatchAck, ProducerError};
