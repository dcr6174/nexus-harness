//! Core contracts, routing and execution kernel for NEXUS.
//!
//! - [`types`]: normalized request / event / capability contracts.
//! - [`error`]: typed errors.
//! - [`provider`]: the adapter trait.
//! - [`kernel`]: deadlines, retries, cancellation and backpressure.
//! - [`router`], [`config`], [`cost`]: control-plane configuration.

pub mod config;
pub mod cost;
pub mod error;
pub mod kernel;
pub mod lifecycle;
pub mod provider;
pub mod redact;
pub mod retry;
pub mod router;
pub mod types;
pub mod usage;

pub use error::{ErrorKind, NexusError};
pub use kernel::{Kernel, Run};
pub use provider::{EventStream, Provider};
pub use types::*;
