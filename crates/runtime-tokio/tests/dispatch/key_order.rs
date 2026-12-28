//! The per-key order check of the keyed pools: two interleaved keys, and deliveries that take
//! longer the earlier they were published.

use std::time::Duration;

use futures::future::join_all;
use ruststream::memory::MemoryBroker;
use ruststream::prelude::*;
use ruststream::testing::TestApp;
use tokio::time;

use crate::common::Order;

const PER_KEY: u32 = 10;
/// The id band says which key a delivery belongs to, so per-key order reads off the recorded
/// deliveries alone.
const BETA_BAND: u32 = 100;

/// Keeps the handler busy longer for an earlier id of a key, so a pool that runs two deliveries of
/// one key at once finishes them in reverse.
pub(super) async fn work(id: u32) {
    let place = id % BETA_BAND;
    time::sleep(Duration::from_millis(u64::from(PER_KEY + 1 - place) * 10)).await;
}

/// Publishes two interleaved keys to `subject` and asserts each key's deliveries keep their order.
/// Needs a paused clock, and a handler that awaits [`work`].
pub(super) async fn keys_stay_in_order(tb: &TestApp<()>, subject: &'static str) {
    let keyed_input = |key: &'static str, id: u32| {
        // The key rides the headers: that is what picks the worker.
        let mut headers = HeaderMap::new();
        headers.insert("partition-key", key);
        (Order { id }, headers)
    };
    let inputs: Vec<_> = (1..=PER_KEY)
        .flat_map(|id| {
            [
                keyed_input("alpha", id),
                keyed_input("beta", id + BETA_BAND),
            ]
        })
        .collect();

    // Injected together, in publish order, so the workers have a stream to keep in order.
    for result in join_all(inputs.iter().map(|(order, headers)| {
        tb.message(order)
            .with_headers(headers.clone())
            .to(subject)
            .publish()
    }))
    .await
    {
        result.expect("publish");
    }

    let seen: Vec<Order> = tb.broker::<MemoryBroker>().subscriber(subject).received();
    for band in [0, BETA_BAND] {
        let ids: Vec<u32> = seen
            .iter()
            .map(|order| order.id)
            .filter(|id| (*id > band) && (*id <= band + PER_KEY))
            .collect();
        assert_eq!(
            ids.len(),
            PER_KEY as usize,
            "the whole band arrives: {ids:?}"
        );
        assert!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "per-key order lost in band {band} on {subject}: {ids:?}",
        );
    }
}
