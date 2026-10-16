//! Shared-memory single-producer / single-consumer ring buffer for wsx IPC.
//!
//! Layout, protocol and safety rules are documented in `ring.rs`. All `unsafe`
//! in the wsx IPC path lives in this crate and nowhere else.

#![deny(unsafe_op_in_unsafe_fn)]

mod doorbell;
mod ring;
mod shm;

pub use doorbell::Doorbell;
pub use ring::{
    channel, Batch, Consumer, Corrupt, Frame, Producer, PushError, ALIGN, KIND_PAD, REC_HDR,
};
pub use shm::Shm;
