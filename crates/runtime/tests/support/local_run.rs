//! Drives a router of the local family with no app around it: the shutdown signal and the detach
//! host the app would supply, and one delivery sent through the opened routes.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use futures::future::join;
use ruststream_core::{
    BytesMut, Connected, FromFramework, HeaderMap, IncomingMessage, OutgoingMessage, PublishPolicy,
    Publisher, Subscriber, SubscriptionSource,
};
use ruststream_memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream_runtime::{Detach, Halt, RunRoutes, ShutdownWait};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::timeout;

/// The app's shutdown: a flag and the waiters it wakes.
#[derive(Default)]
struct Stop {
    flag: AtomicBool,
    notify: Notify,
}

impl Stop {
    fn stop(&self) {
        self.flag.store(true, Ordering::Relaxed);
        self.notify.notify_waiters();
    }
}

impl ShutdownWait for &Stop {
    type Wait<'a>
        = Notified<'a>
    where
        Self: 'a;

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
    }

    fn cancelled(&self) -> Notified<'_> {
        self.notify.notified()
    }
}

impl Halt for &Stop {
    fn fail(&self, _subscription: &str, _reason: &str) {
        self.stop();
    }

    fn stream_ended(&self, _subscription: &str) {}
}

/// The runner's host: counts the work a delivery left behind.
#[derive(Default)]
struct CountDetached(AtomicUsize);

impl Detach for CountDetached {
    fn detach<Work>(&self, _work: Work)
    where
        Work: Future<Output = ()> + 'static,
    {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn detach_after<Work>(&self, _delay: Duration, _work: Work)
    where
        Work: Future<Output = ()> + 'static,
    {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// What a run produced: the first delivery on the watched name, and the work left detached.
pub(crate) struct Ran {
    pub(crate) payload: Vec<u8>,
    pub(crate) headers: HeaderMap,
    pub(crate) detached: usize,
}

/// Runs `routes`, publishes `payload` to `from` and returns the first delivery on `watch`.
pub(crate) async fn run_one(
    connected: &Connected<LocalMemoryBroker<4>>,
    routes: impl RunRoutes<()>,
    from: &str,
    payload: &[u8],
    watch: &'static str,
) -> Ran {
    let mut watched = LocalMemorySource::new(watch)
        .subscribe(connected)
        .await
        .expect("the watched name subscribes");
    let publisher = LocalMemoryPublish
        .pair(connected)
        .await
        .expect("the publisher pairs");
    let stop = Stop::default();
    let host = CountDetached::default();

    let ((), seen) = join(routes.run(&stop, &Arc::new(()), &host), async {
        let message = OutgoingMessage::with_payload(from, BytesMut::from(payload));
        publisher
            .send(message, None, FromFramework::__VALUE)
            .await
            .expect("the bus takes it");
        // A guard, not a wait: the delivery is published within the same few polls, and the
        // timeout only ends a run whose publish never left.
        let seen = timeout(Duration::from_secs(5), pin!(watched.stream()).next())
            .await
            .ok()
            .flatten();
        stop.stop();
        seen
    })
    .await;

    let seen = seen.expect("a publish").expect("a delivery");
    Ran {
        payload: seen.payload().to_vec(),
        headers: seen.headers().clone(),
        detached: host.0.load(Ordering::Relaxed),
    }
}
