//! A transaction that has no `send` buffers nothing, so it does not build.

use ruststream::{Lend, Transaction};

struct Silent;

impl Transaction for Silent {
    type Payload = Lend;
    type Error = std::io::Error;
    type Options = ();

    async fn commit(self) -> Result<(), std::io::Error> {
        Ok(())
    }

    async fn abort(self) -> Result<(), std::io::Error> {
        Ok(())
    }
}

fn main() {}
