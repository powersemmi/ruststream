//! The type of a response has to be one the request can read: the error is on the declaration.

use ruststream::memory::prelude::*;
use serde::Serialize;

struct Quote {
    price: u64,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

fn main() {}
