//! wsx gateway: owns every client socket; forwards calls to workers over a link.

#![forbid(unsafe_code)]

pub mod cluster;
pub mod config;
pub mod link;
pub mod registry;
pub mod server;
pub mod tls;
