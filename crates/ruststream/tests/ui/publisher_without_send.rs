//! A publisher that has no `send` sends nothing, so it does not build.

use ruststream::{Lend, Publisher};

#[derive(Clone)]
struct Silent;

impl Publisher for Silent {
    type Payload = Lend;
    type Error = std::io::Error;
    type Options = ();
}

fn main() {}
