//! The compio app builder: what a built `RustStream` tells about itself and how it places its
//! mounts over the cores, and how it runs: start, health and teardown.

#[path = "../support/bare.rs"]
mod bare;
mod batch;
mod builder;
mod connect;
mod counts;
mod harness;
mod health;
mod lifecycle;
#[path = "../../../runtime/tests/support/log_capture.rs"]
mod log_capture;
mod methods;
mod publish_layers;
mod replies;
mod retry;
mod scope;
mod shutdown;
mod support;
