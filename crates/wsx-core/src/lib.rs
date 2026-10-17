//! Pure logic shared by the wsx gateway: link records, frame inspection and
//! construction, rate limits, topic state. No I/O, no async, no `unsafe`.

#![forbid(unsafe_code)]

pub mod frames;
pub mod limits;
pub mod peek;
pub mod record;
pub mod template;
pub mod topic;
