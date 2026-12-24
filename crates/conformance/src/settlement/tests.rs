//! The settlement checks against the reference broker, and against broken doubles of it that
//! each check must catch.

use std::{
    future::{pending, ready},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::{Stream, StreamExt, stream};
use tokio::{runtime::Handle, time::sleep};

use super::{Answer, Answers, Settle, matches_in_process, suite};
use crate::harness::{self, InProcessBroker};
use ruststream::memory::{
    ClosedMemoryBroker, ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage,
    MemoryPublisher, MemorySource, MemorySubscriber,
};
use ruststream_core::PublishOutcome;
use ruststream_core::{
    AckError, AddressedCopies, Broker, ConnectedBroker, FromFramework, HeaderMap, IncomingMessage,
    Lend, OutgoingMessage, Publisher, RawMessage, Subscriber, SubscriptionSource,
};
use ruststream_runtime::testing::{Coordinator, InProcess, TestableBroker};

/// The one defect a double carries, each the shape of one a broker crate shipped or could ship.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flaw {
    /// None: the double behaves as the memory broker does.
    Honest,
    /// `ack` answers `Ok` and hands the delivery back.
    AckRequeues,
    /// `nack(false)` answers `Ok` and hands the delivery back.
    RejectRequeues,
    /// `nack(true)` answers `Ok` and drops the delivery.
    RequeueDrops,
    /// A delivery dropped unsettled is consumed, as if acknowledged on receive.
    DropConsumes,
    /// A delivery dropped unsettled goes back through a task on the dropping caller's runtime.
    DropSpawnsOnCaller,
    /// Acknowledging a delivery consumes every earlier one of its subscription, the way a
    /// cumulative offset commit does.
    CumulativeCommit,
    /// `nack_after` redelivers at once, the way a delay rounded down to zero seconds does.
    RoundsDelayDown,
    /// The server settles nothing, and the in-process transport claims `ack` and `nack(false)`.
    ClaimsInProcess,
    /// `nack(false)` answers `Unsupported` and leaves the delivery unsettled, so it comes back.
    RejectUnsupported,
    /// The first `ack` answers `Ok` and is lost with its connection: a new connection to the
    /// subscription gets the delivery again, where `back` puts it.
    AckLostOnReconnect { back: Back },
    /// A delivery dropped unsettled comes back twice.
    DropDuplicates,
    /// `ack` fails.
    AckFails,
    /// `shutdown` fails.
    ShutdownFails,
    /// `connect` never returns.
    ConnectHangs,
}

/// Where a new connection hands back the delivery whose acknowledgement was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Back {
    /// Ahead of the first message the new connection reads.
    Ahead,
    /// Right behind it.
    Behind,
    /// Behind it, once [`LATE`] has passed, the way a visibility timeout hands it back.
    Late,
}

/// How long after the first message [`Back::Late`] hands the lost delivery back, and the
/// redelivery timeout the suite is told for it.
const LATE: Duration = Duration::from_secs(5);

/// A delivery whose acknowledgement was lost, waiting for the next subscription to its name.
#[derive(Debug, Default)]
struct Lost {
    /// Set by the one acknowledgement that is lost.
    taken: AtomicBool,
    pending: Mutex<Option<(String, MemoryMessage)>>,
}

/// A broker whose deliveries carry `flaw` over the memory broker's transport.
#[derive(Debug, Clone)]
struct Flawed {
    inner: MemoryBroker,
    flaw: Flaw,
    lost: Arc<Lost>,
}

impl Flawed {
    fn new(flaw: Flaw) -> Self {
        Self {
            inner: MemoryBroker::new(),
            flaw,
            lost: Arc::default(),
        }
    }

    async fn connect_as(self, in_process: bool) -> Result<FlawedConnected, MemoryError> {
        if self.flaw == Flaw::ConnectHangs {
            pending::<()>().await;
        }
        let inner = self.inner.connect().await?;
        Ok(FlawedConnected {
            inner,
            flaw: self.flaw,
            in_process,
            lost: self.lost,
        })
    }
}

impl Broker for Flawed {
    type Error = MemoryError;
    type Connected = FlawedConnected;

    fn connect(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        self.connect_as(false)
    }
}

impl InProcess for Flawed {
    fn connect_in_process(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        self.connect_as(true)
    }
}

struct FlawedConnected {
    inner: ConnectedMemoryBroker,
    flaw: Flaw,
    in_process: bool,
    lost: Arc<Lost>,
}

impl FlawedConnected {
    fn publisher(&self) -> MemoryPublisher {
        self.inner.publisher()
    }
}

impl ConnectedBroker for FlawedConnected {
    type Error = MemoryError;
    type Closed = ClosedMemoryBroker;

    async fn shutdown(self) -> Result<Self::Closed, Self::Error> {
        let closed = self.inner.shutdown().await?;
        if self.flaw == Flaw::ShutdownFails {
            return Err(MemoryError::ShutDown);
        }
        Ok(closed)
    }
}

impl TestableBroker for FlawedConnected {
    fn install_coordinator(&self, coordinator: Coordinator) {
        self.inner.install_coordinator(coordinator);
    }

    fn inject(&self, message: OutgoingMessage<'_>) {
        self.inner.inject(message);
    }

    fn published(&self, name: &str) -> Vec<RawMessage> {
        self.inner.published(name)
    }
}

#[derive(Debug, Clone)]
struct FlawedSource(MemorySource);

impl SubscriptionSource<FlawedConnected> for FlawedSource {
    type Subscriber = FlawedSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        SubscriptionSource::<ConnectedMemoryBroker>::name(&self.0)
    }

    async fn subscribe(self, connected: &FlawedConnected) -> Result<FlawedSubscriber, MemoryError> {
        let name = SubscriptionSource::<ConnectedMemoryBroker>::name(&self.0).to_owned();
        let inner = self.0.subscribe(&connected.inner).await?;
        Ok(FlawedSubscriber {
            inner,
            name,
            bus: connected.inner.clone(),
            flaw: connected.flaw,
            in_process: connected.in_process,
            next: 0,
            committed: Arc::new(AtomicU64::new(0)),
            lost: Arc::clone(&connected.lost),
        })
    }
}

struct FlawedSubscriber {
    inner: MemorySubscriber,
    name: String,
    bus: ConnectedMemoryBroker,
    flaw: Flaw,
    in_process: bool,
    /// The sequence number the next delivery gets.
    next: u64,
    /// Under [`Flaw::CumulativeCommit`], every delivery numbered below this one is committed.
    committed: Arc<AtomicU64>,
    lost: Arc<Lost>,
}

impl FlawedSubscriber {
    /// The delivery whose acknowledgement was lost, when it belongs to this subscription.
    fn lost_here(&self) -> Option<MemoryMessage> {
        let mut pending = self.lost.pending.lock().expect("poisoned");
        if pending.as_ref().is_some_and(|(name, _)| *name == self.name) {
            pending.take().map(|(_, lost)| lost)
        } else {
            None
        }
    }
}

impl Subscriber for FlawedSubscriber {
    type Message = FlawedMessage;
    type Error = <MemorySubscriber as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        let (flaw, in_process) = (self.flaw, self.in_process);
        // Read once, when the stream opens: a delivery lost on an earlier connection is what a
        // new connection finds waiting.
        let mut lost = self.lost_here();
        let ahead = match flaw {
            Flaw::AckLostOnReconnect { back: Back::Ahead } => lost.take(),
            _ => None,
        };
        let committed = Arc::clone(&self.committed);
        let (bus, name, lost_acks) = (self.bus.clone(), self.name.clone(), Arc::clone(&self.lost));
        let late = matches!(flaw, Flaw::AckLostOnReconnect { back: Back::Late });
        let next = &mut self.next;
        let mut wrap = move |inner| {
            let seq = *next;
            *next += 1;
            FlawedMessage {
                inner: Some(inner),
                flaw,
                in_process,
                seq,
                committed: Arc::clone(&committed),
                bus: bus.clone(),
                name: name.clone(),
                lost: Arc::clone(&lost_acks),
            }
        };
        stream::iter(ahead.map(Ok))
            .chain(self.inner.stream())
            .flat_map(move |delivery| {
                // Behind the first delivery, where the flaw puts the lost one.
                let behind = lost.take().map(Ok);
                stream::once(ready(delivery)).chain(
                    stream::once(async move {
                        if late && behind.is_some() {
                            sleep(LATE).await;
                        }
                        behind
                    })
                    .filter_map(ready),
                )
            })
            .map(move |delivery| delivery.map(&mut wrap))
    }
}

struct FlawedMessage {
    inner: Option<MemoryMessage>,
    flaw: Flaw,
    in_process: bool,
    seq: u64,
    committed: Arc<AtomicU64>,
    /// The connection the delivery came over, which [`Flaw::DropDuplicates`] publishes its copy
    /// through.
    bus: ConnectedMemoryBroker,
    name: String,
    lost: Arc<Lost>,
}

impl FlawedMessage {
    fn take(&mut self) -> MemoryMessage {
        self.inner
            .take()
            .expect("a delivery is present until it is settled")
    }

    fn present(&self) -> &MemoryMessage {
        self.inner
            .as_ref()
            .expect("a delivery is present until it is settled")
    }
}

/// Consumes a memory delivery without handing it back.
fn consume(inner: MemoryMessage) {
    let _ = inner.into_raw();
}

impl IncomingMessage for FlawedMessage {
    fn payload(&self) -> &[u8] {
        self.present().payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.present().headers()
    }
}

impl Settle for FlawedMessage {
    fn ack(mut self) -> impl Future<Output = Result<(), AckError>> + Send {
        let inner = self.take();
        let (flaw, in_process) = (self.flaw, self.in_process);
        if flaw == Flaw::CumulativeCommit {
            self.committed.fetch_max(self.seq, Ordering::SeqCst);
        }
        let lost = matches!(flaw, Flaw::AckLostOnReconnect { .. })
            && !self.lost.taken.swap(true, Ordering::SeqCst);
        let inner = if lost {
            *self.lost.pending.lock().expect("poisoned") = Some((self.name.clone(), inner));
            None
        } else {
            Some(inner)
        };
        async move {
            let Some(inner) = inner else {
                return Ok(());
            };
            match flaw {
                Flaw::AckFails => Err(AckError::Broker(Box::new(MemoryError::ShutDown))),
                Flaw::AckRequeues => inner.nack(true).await,
                Flaw::ClaimsInProcess => {
                    consume(inner);
                    if in_process {
                        Ok(())
                    } else {
                        Err(AckError::Unsupported)
                    }
                }
                _ => inner.ack().await,
            }
        }
    }

    fn nack(mut self, requeue: bool) -> impl Future<Output = Result<(), AckError>> + Send {
        let inner = self.take();
        let (flaw, in_process) = (self.flaw, self.in_process);
        async move {
            match flaw {
                Flaw::RejectRequeues if !requeue => inner.nack(true).await,
                Flaw::RequeueDrops if requeue => inner.nack(false).await,
                // Dropped unsettled: the memory broker hands it back.
                Flaw::RejectUnsupported if !requeue => {
                    drop(inner);
                    Err(AckError::Unsupported)
                }
                Flaw::ClaimsInProcess => {
                    consume(inner);
                    if in_process && !requeue {
                        Ok(())
                    } else {
                        Err(AckError::Unsupported)
                    }
                }
                _ => inner.nack(requeue).await,
            }
        }
    }

    fn supports_nack_after(&self) -> bool {
        self.flaw != Flaw::ClaimsInProcess && self.present().supports_nack_after()
    }

    fn nack_after(mut self, delay: Duration) -> impl Future<Output = Result<(), AckError>> + Send {
        let inner = self.take();
        let flaw = self.flaw;
        async move {
            if flaw == Flaw::RoundsDelayDown {
                inner.nack(true).await
            } else {
                inner.nack_after(delay).await
            }
        }
    }
}

impl Drop for FlawedMessage {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        match self.flaw {
            Flaw::DropConsumes | Flaw::ClaimsInProcess => consume(inner),
            Flaw::CumulativeCommit if self.seq < self.committed.load(Ordering::SeqCst) => {
                consume(inner);
            }
            Flaw::DropDuplicates => {
                self.bus
                    .inject(OutgoingMessage::new(&self.name, inner.payload()));
                drop(inner);
            }
            Flaw::DropSpawnsOnCaller => {
                let pending = HandedBackLater(Some(inner));
                match Handle::try_current() {
                    Ok(caller) => drop(caller.spawn(async move {
                        sleep(Duration::from_millis(20)).await;
                        pending.hand_back();
                    })),
                    Err(_) => drop(pending),
                }
            }
            // The memory broker hands an unsettled delivery back itself.
            _ => drop(inner),
        }
    }
}

/// A delivery on its way back through a task: lost when the task never gets to hand it back.
struct HandedBackLater(Option<MemoryMessage>);

impl HandedBackLater {
    fn hand_back(mut self) {
        drop(self.0.take());
    }
}

impl Drop for HandedBackLater {
    fn drop(&mut self) {
        if let Some(inner) = self.0.take() {
            consume(inner);
        }
    }
}

/// A publisher whose every publish fails.
#[derive(Clone)]
struct Refusing;

impl Publisher for Refusing {
    type Payload = Lend;
    type Error = MemoryError;
    type Options = ();

    fn send<'msg>(
        &self,
        _msg: OutgoingMessage<'msg, &'msg [u8]>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Lend>> + Send {
        ready(Err(MemoryError::ShutDown.into()))
    }
}

async fn run_suite_on(flaw: Flaw) -> Answers {
    let broker = Flawed::new(flaw);
    suite(
        || broker.clone(),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
        Duration::ZERO,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_memory_broker_passes_and_settles_everything() {
    let broker = MemoryBroker::new();
    let answers = suite(
        || broker.clone(),
        |name| MemorySource::new(name),
        ConnectedMemoryBroker::publisher,
        Duration::ZERO,
    )
    .await;
    assert_eq!(
        answers,
        Answers {
            ack: Answer::Settled,
            reject: Answer::Settled,
            requeue: Answer::Settled,
            delay: true,
        },
    );
}

// `make_source` stays a closure: its bound is higher-ranked, so a bare constructor path would bind
// one concrete lifetime and fail to type-check.
#[allow(clippy::redundant_closure)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_memory_broker_answers_alike_in_process() {
    // Clones of one broker: the second connection of a check reaches what the first one left.
    let broker = MemoryBroker::new();
    matches_in_process(
        || broker.clone(),
        |name| MemorySource::new(name),
        ConnectedMemoryBroker::publisher,
        // The bus hands an unsettled delivery back at once.
        Duration::ZERO,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_memory_broker_per_connection_passes_too() {
    // Each connection a world of its own: nothing survives the reconnect, which is what a bus
    // without durability does, and the unsettled deliveries come back before it.
    suite(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        ConnectedMemoryBroker::publisher,
        Duration::ZERO,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_honest_double_passes() {
    run_suite_on(Flaw::Honest).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement ack consumes: the settled delivery came back on its \
                           subscription"
)]
async fn an_ack_that_hands_the_delivery_back_fails() {
    run_suite_on(Flaw::AckRequeues).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement nack(false) drops: the settled delivery came back on its \
                           subscription"
)]
async fn a_reject_that_hands_the_delivery_back_fails() {
    run_suite_on(Flaw::RejectRequeues).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "settlement nack(true) returns: no delivery arrived")]
async fn a_requeue_that_drops_the_delivery_fails() {
    run_suite_on(Flaw::RequeueDrops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement out of order: deliveries released without a settlement \
                           never came back"
)]
async fn a_cumulative_commit_fails() {
    run_suite_on(Flaw::CumulativeCommit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement out of order: deliveries released without a settlement \
                           never came back"
)]
async fn a_drop_that_consumes_fails() {
    run_suite_on(Flaw::DropConsumes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement unsettled drop: deliveries released without a settlement \
                           never came back"
)]
async fn a_drop_that_hands_back_on_the_callers_runtime_fails() {
    run_suite_on(Flaw::DropSpawnsOnCaller).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "the in-process transport answers settlements differently from the \
                           server"
)]
async fn an_in_process_transport_claiming_settlements_fails() {
    let broker = Flawed::new(Flaw::ClaimsInProcess);
    matches_in_process(
        || broker.clone(),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
        Duration::ZERO,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transport_that_settles_nothing_passes_on_its_own() {
    // Honest on the server: every settlement unsupported, and nothing to redeliver.
    let broker = Flawed::new(Flaw::ClaimsInProcess);
    let answers = suite(
        || broker.clone(),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
        Duration::ZERO,
    )
    .await;
    assert_eq!(answers.requeue, Answer::Unsupported);
    // The same double in process claims what the server refuses; the suite alone reads that as
    // a transport with acknowledgement and no requeue, which is why the comparison exists.
    let claimed = suite(
        || InProcessBroker::new(broker.clone()),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
        Duration::ZERO,
    )
    .await;
    assert_ne!(claimed, answers);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_honest_double_passes_the_delay_floor() {
    harness::lifecycle(
        || Flawed::new(Flaw::Honest),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "a broker that ignores the delay or rounds it down redelivers before it runs out"
)]
async fn a_delay_rounded_down_fails_the_lifecycle() {
    harness::lifecycle(
        || Flawed::new(Flaw::RoundsDelayDown),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reject_answered_unsupported_may_come_back() {
    // The delivery stays unsettled, so the memory broker hands it back at once.
    let answers = run_suite_on(Flaw::RejectUnsupported).await;
    assert_eq!(answers.reject, Answer::Unsupported);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement ack consumes: the settled delivery came back on a new connection to its \
                subscription: \"settled\""
)]
async fn an_ack_lost_on_reconnect_fails_ahead_of_the_sentinel() {
    run_suite_on(Flaw::AckLostOnReconnect { back: Back::Ahead }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement ack consumes: the settled delivery came back on a new connection to its \
                subscription within"
)]
async fn an_ack_lost_on_reconnect_fails_behind_the_sentinel() {
    run_suite_on(Flaw::AckLostOnReconnect { back: Back::Behind }).await;
}

// A paused clock, so the redelivery timeout the late copy waits out passes at once.
#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "settlement ack consumes: the settled delivery came back on a new connection to its \
                subscription within"
)]
async fn an_ack_lost_on_reconnect_fails_when_it_comes_back_late() {
    let broker = Flawed::new(Flaw::AckLostOnReconnect { back: Back::Late });
    suite(
        || broker.clone(),
        |name| FlawedSource(MemorySource::new(name)),
        FlawedConnected::publisher,
        LATE,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement out of order: an unexpected delivery arrived while waiting for the \
                unsettled ones: \"first\""
)]
async fn an_unsettled_drop_that_comes_back_twice_fails() {
    run_suite_on(Flaw::DropDuplicates).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement ack consumes: ack must succeed or be unsupported, got: Broker"
)]
async fn an_ack_that_fails_fails() {
    run_suite_on(Flaw::AckFails).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(
    expected = "settlement ack consumes: the broker must shut down cleanly, got: ShutDown"
)]
async fn a_shutdown_that_fails_fails() {
    run_suite_on(Flaw::ShutdownFails).await;
}

// A paused clock, so the step timeout runs out at once instead of in real seconds.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "settlement ack consumes: connect hung")]
async fn a_connect_that_hangs_fails() {
    run_suite_on(Flaw::ConnectHangs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "settlement ack consumes: the publish must succeed, got: ShutDown")]
async fn a_publish_that_fails_fails() {
    let broker = Flawed::new(Flaw::Honest);
    suite(
        || broker.clone(),
        |name| FlawedSource(MemorySource::new(name)),
        |_: &FlawedConnected| Refusing,
        Duration::ZERO,
    )
    .await;
}
