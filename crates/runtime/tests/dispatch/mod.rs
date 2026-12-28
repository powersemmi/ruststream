//! The dispatch tests: each file is a module of it.

mod after_settlement;
mod batch_error;
mod decode_error;
pub(crate) mod error;
pub(crate) mod failed_message;
mod headers;
mod out_continuation;
mod post_settle_hooks;
mod publish_unsent;
mod redelivery;
mod settle;
