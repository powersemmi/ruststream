//! The type of an answer has to be one the question can read: the error is on the declaration.

use ruststream::memory::prelude::*;
use serde::Serialize;

struct Quote {
    price: u64,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.ask", response = Quote)]
struct Ask {
    id: u64,
}

fn main() {}
