//! Shared-memory single-producer / single-consumer ring buffer for wsx IPC.
//!
//! Layout, protocol and safety rules are documented in `ring.rs`. All `unsafe`
//! in the wsx IPC path lives in this crate and nowhere else.

#![deny(unsafe_op_in_unsafe_fn)]

#[cfg(feature = "tokio")]
mod async_bell;
mod doorbell;
pub mod fdpass;
mod ring;
mod shm;

#[cfg(feature = "tokio")]
pub use async_bell::AsyncBell;
pub use doorbell::Doorbell;
pub use ring::{
    channel, consumer, producer, Batch, Consumer, Corrupt, Frame, Parts, Producer, PushError,
    ALIGN, KIND_PAD, REC_HDR,
};
pub use shm::Shm;
