//! What a live settle waits for: a broker behind a network holds the messages in flight, so the
//! harness counts what each subscription is owed against what reached it. The bodies of the two
//! only ever add waiting: a publish whose body has not come is not stood for by another delivery.

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::Ordering;
use core::time::Duration;

use ruststream_core::__alloc::bytes::Bytes;
use tokio::time;
use tokio::time::Instant;

use self::bodies::{came, missing_bodies};
use super::{Coordinator, Published, Record};
use crate::testing::TestError;

mod bodies;

/// How long a live settle waits with nothing running and nothing happening. After it a requeued
/// delivery is taken to be dropped by the broker (a delivery limit of its own), and a delivery
/// with a body no publish had is taken to stand for a publish whose body has not come.
const REQUEUE_GRACE: Duration = Duration::from_secs(1);

/// A subscription a live settle waits on: its identity, the broker it belongs to, and its name.
#[derive(Clone, Debug)]
pub struct LiveSubscription {
    pub(crate) id: usize,
    pub(crate) scope_id: usize,
    pub(crate) name: String,
}

/// How each broker of the app routes a destination to its subscriptions: the broker's
/// registration, the destination, and the names subscribed on that broker, answered with the
/// positions of those the broker delivers to
/// ([`TestableBroker::routes`](super::TestableBroker::routes)).
pub(crate) type Routing<'a> = &'a (dyn Fn(usize, &str, &[&str]) -> Vec<usize> + Sync);

/// A subscription a live settle is still waiting on.
struct Unsettled {
    subscription: String,
    handled: usize,
    expected: usize,
    /// Every delivery still missing, on any subscription, is a requeue the broker may never make.
    requeue_only: bool,
}

/// How long each log is: a settle that waited in quiet checks that nothing was added.
pub(super) type Seen = [usize; 4];

/// One read of what is owed.
struct Standing {
    /// The first subscription with a publish that has certainly not come: its body is short, and
    /// no delivery there has a body that could be it, changed on the way.
    lost: Option<Unsettled>,
    /// The first subscription whose count of deliveries is short.
    owed: Option<Unsettled>,
    /// Some subscription has a body short and a delivery whose body no publish had.
    excused: bool,
    /// Whether that delivery is taken for the publish: a quiet second found nothing new.
    passed: bool,
    running: bool,
    seen: Seen,
}

/// A redelivery a broker accepted to make at `due`, to the subscription of the app numbered
/// `subscription`.
pub(super) struct DueRedelivery {
    subscription: usize,
    due: Instant,
    /// Made by a requeue, which promises nothing: a broker with a delivery limit of its own takes
    /// it and drops the message.
    requeued: bool,
}

impl Coordinator {
    /// Notes the bodies of the batch elements of the subscription numbered `subscription` that
    /// were settled without reaching the handler. They count as handled for a live settle and
    /// nothing else.
    pub(crate) fn note_refused(&self, subscription: usize, bodies: impl Iterator<Item = Bytes>) {
        self.inner
            .refused
            .lock()
            .expect("coordinator refused mutex poisoned")
            .entry(subscription)
            .or_default()
            .extend(bodies);
    }

    /// The bodies of the elements of the subscription numbered `subscription` noted as refused.
    #[cfg(test)]
    pub(crate) fn refused_bodies(&self, subscription: usize) -> Vec<Bytes> {
        self.inner
            .refused
            .lock()
            .expect("coordinator refused mutex poisoned")
            .get(&subscription)
            .cloned()
            .unwrap_or_default()
    }

    /// Notes that a broker accepted to redeliver a delivery of the subscription numbered
    /// `subscription` after `delay` on its own timer.
    pub(crate) fn expect_redelivery(&self, subscription: usize, delay: Duration) {
        self.expect(DueRedelivery {
            subscription,
            due: Instant::now() + delay,
            requeued: false,
        });
    }

    /// Notes that a broker took back a delivery of the subscription numbered `subscription` to
    /// deliver it again.
    pub(crate) fn expect_requeue(&self, subscription: usize) {
        self.expect(DueRedelivery {
            subscription,
            due: Instant::now(),
            requeued: true,
        });
    }

    fn expect(&self, redelivery: DueRedelivery) {
        self.inner
            .redeliveries
            .lock()
            .expect("coordinator redeliveries mutex poisoned")
            .push(redelivery);
        self.inner.notify.notify_waiters();
    }

    /// What each subscription is owed (every publish its broker delivers to it, as that
    /// broker's routing says, and every redelivery due to it by now) against what it has handled,
    /// by count and by body, and whether anything is running. All of one moment.
    ///
    /// `quiet` is what the logs held when a wait of [`REQUEUE_GRACE`] found them quiet. It passes
    /// the bodies a delivery may stand for, and with nothing missing but requeues forgets those
    /// for the rest of the run, unless one was made less than [`REQUEUE_GRACE`] ago: the app
    /// moved on after the wait, and is waited for afresh.
    fn standing(
        &self,
        subscriptions: &[LiveSubscription],
        routing: Routing<'_>,
        quiet: Option<Seen>,
    ) -> Standing {
        // Why all four are held while the running count is read: read one after another, a
        // dispatch that publishes and ends in between is seen by neither answer. Every writer
        // takes one of these locks alone, so taking them together cannot deadlock.
        let records = self
            .inner
            .records
            .lock()
            .expect("coordinator records mutex poisoned");
        let refused = self
            .inner
            .refused
            .lock()
            .expect("coordinator refused mutex poisoned");
        let published = self
            .inner
            .published
            .lock()
            .expect("coordinator published mutex poisoned");
        let mut redeliveries = self
            .inner
            .redeliveries
            .lock()
            .expect("coordinator redeliveries mutex poisoned");
        let running = self.inner.in_flight.load(Ordering::SeqCst) > 0;
        let now = Instant::now();
        let came = came(&records, &refused, subscriptions);
        let handled: Vec<usize> = came.iter().map(Vec::len).collect();
        let (mut promised, awaited) = Self::routed_publishes(&published, subscriptions, routing);
        Self::add_due_redeliveries(&redeliveries, false, subscriptions, now, &mut promised);
        let mut expected = promised.clone();
        Self::add_due_redeliveries(&redeliveries, true, subscriptions, now, &mut expected);

        let mut lost = None;
        let mut excused = false;
        for ((subscription, awaited), came) in subscriptions.iter().zip(&awaited).zip(&came) {
            let (short, unknown) = missing_bodies(awaited, came);
            if short == 0 {
                continue;
            }
            if unknown {
                excused = true;
            } else if lost.is_none() {
                lost = Some(Unsettled {
                    subscription: subscription.name.clone(),
                    handled: came.len(),
                    expected: came.len() + short,
                    requeue_only: false,
                });
            }
        }
        let mut seen = [
            records.len(),
            refused.values().map(Vec::len).sum(),
            published.len(),
            redeliveries.len(),
        ];
        let passed = quiet == Some(seen)
            || *self
                .inner
                .accepted
                .lock()
                .expect("coordinator accepted mutex poisoned")
                == Some(seen);

        let requeue_only = handled
            .iter()
            .zip(&promised)
            .all(|(&handled, &promised)| handled >= promised);
        let grace_had = redeliveries
            .iter()
            .filter(|due| due.requeued)
            .all(|due| due.due + REQUEUE_GRACE <= now);
        // A publish still certainly on its way keeps the requeues: the settle is not over.
        if quiet.is_some() && grace_had && requeue_only && !running && lost.is_none() {
            Self::forget_requeues(&mut redeliveries, subscriptions, &handled, &expected);
            expected = promised;
            seen[3] = redeliveries.len();
        }
        drop((records, refused, published, redeliveries));
        Standing {
            lost,
            owed: Self::first_unsettled(subscriptions, &handled, expected, requeue_only),
            excused,
            passed,
            running,
            seen,
        }
    }

    /// Removes, for each subscription, as many requeues as deliveries it is still missing.
    fn forget_requeues(
        redeliveries: &mut Vec<DueRedelivery>,
        subscriptions: &[LiveSubscription],
        handled: &[usize],
        expected: &[usize],
    ) {
        for ((subscription, &handled), &expected) in subscriptions.iter().zip(handled).zip(expected)
        {
            let mut missing = expected.saturating_sub(handled);
            redeliveries.retain(|due| {
                let forget = missing > 0 && due.requeued && due.subscription == subscription.id;
                missing -= usize::from(forget);
                !forget
            });
        }
    }

    /// How many recorded publishes each subscription is owed, in `subscriptions` order: a publish
    /// counts for the subscriptions of its own broker that the broker's routing delivers it to.
    /// With it, the bodies of those that are no retry copy or dead letter, which carry a
    /// delivery's body and not one of their own.
    fn routed_publishes<'a>(
        published: &'a [Published],
        subscriptions: &[LiveSubscription],
        routing: Routing<'_>,
    ) -> (Vec<usize>, Vec<Vec<&'a [u8]>>) {
        let mut expected = vec![0; subscriptions.len()];
        let mut awaited = vec![Vec::new(); subscriptions.len()];
        for publish in published {
            // A publish is its own broker's: only that broker's subscriptions, and among them
            // only those its routing delivers to, owe it.
            let on: Vec<usize> = (0..subscriptions.len())
                .filter(|&index| subscriptions[index].scope_id == publish.scope_id)
                .collect();
            if on.is_empty() {
                continue;
            }
            let names: Vec<&str> = on
                .iter()
                .map(|&index| subscriptions[index].name.as_str())
                .collect();
            for position in routing(publish.scope_id, publish.entry.message().name(), &names) {
                if let Some(&index) = on.get(position) {
                    expected[index] += 1;
                    if !publish.entry.is_copy() {
                        awaited[index].push(publish.entry.message().payload());
                    }
                }
            }
        }
        (expected, awaited)
    }

    /// Adds to `expected` every redelivery due to each subscription by `now`, of the requeues or
    /// of the promised ones as `requeued` says.
    fn add_due_redeliveries(
        redeliveries: &[DueRedelivery],
        requeued: bool,
        subscriptions: &[LiveSubscription],
        now: Instant,
        expected: &mut [usize],
    ) {
        for (index, subscription) in subscriptions.iter().enumerate() {
            expected[index] += redeliveries
                .iter()
                .filter(|due| {
                    due.requeued == requeued
                        && due.subscription == subscription.id
                        && due.due <= now
                })
                .count();
        }
    }

    /// The first subscription that has handled fewer deliveries than `expected` says it is owed.
    fn first_unsettled(
        subscriptions: &[LiveSubscription],
        handled: &[usize],
        expected: Vec<usize>,
        requeue_only: bool,
    ) -> Option<Unsettled> {
        subscriptions.iter().zip(handled).zip(expected).find_map(
            |((subscription, &handled), expected)| {
                (handled < expected).then(|| Unsettled {
                    subscription: subscription.name.clone(),
                    handled,
                    expected,
                    requeue_only,
                })
            },
        )
    }

    /// Waits until every subscription in `subscriptions` has handled what it is owed and no
    /// handler is running, or fails once `deadline` has passed. A requeued delivery the broker
    /// does not hand back within [`REQUEUE_GRACE`] of quiet is given up on without an error; a
    /// deadline that ends the quiet sooner fails.
    ///
    /// The count of deliveries decides, and the bodies only add waiting. A publish whose body has
    /// not come is waited for up to the deadline. Where a delivery with a body no publish had may
    /// be that publish, changed on the way, the count decides after [`REQUEUE_GRACE`] of quiet.
    ///
    /// # Errors
    ///
    /// Returns [`TestError::NotSettled`] naming the subscription still owed a delivery, or the
    /// running handler, when the deadline passes first.
    #[doc(hidden)]
    pub async fn settle_live(
        &self,
        subscriptions: &[LiveSubscription],
        routing: Routing<'_>,
        deadline: Duration,
    ) -> Result<(), TestError> {
        // Why a deadline: a live broker holds the messages in flight, and nothing in this process
        // can read its queues to tell a message still on its way from one that will never arrive.
        let until = Instant::now() + deadline;
        let mut waited_out = None;
        // Whether the count was met at some moment of this settle: the bodies only add waiting,
        // so the deadline does not turn that into an error.
        let mut met = false;
        loop {
            // Interest is registered before the state is read, so a record or a settlement landing
            // in between still wakes the wait below.
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let now = self.standing(subscriptions, routing, waited_out.take());
            let counted = now.lost.is_none() && now.owed.is_none() && !now.running;
            let pending = now.excused && !now.passed;
            if counted && !pending {
                self.accept(&now);
                return Ok(());
            }
            met |= counted;
            // Every event restarts the grace, so it measures quiet rather than the whole chain.
            let after_quiet = !now.running
                && (pending || now.owed.as_ref().is_some_and(|owed| owed.requeue_only));
            // A deadline inside the grace cuts it short, and a service that retries without a limit
            // is between two deliveries at most moments: nothing is given up on then.
            let quiet = Instant::now() + REQUEUE_GRACE;
            let grace = after_quiet && quiet <= until;
            let wake = if grace { quiet } else { until };
            if time::timeout_at(wake, notified).await.is_err() {
                if grace {
                    waited_out = Some(now.seen);
                    continue;
                }
                if met && now.lost.is_none() {
                    self.accept(&now);
                    return Ok(());
                }
                let (subscription, handled, expected) =
                    now.lost.or(now.owed).map_or((None, 0, 0), |owed| {
                        (Some(owed.subscription), owed.handled, owed.expected)
                    });
                return Err(TestError::NotSettled {
                    subscription,
                    handled,
                    expected,
                    deadline,
                });
            }
        }
    }

    /// Remembers what the logs held when a settle passed a body by the quiet, so that the next
    /// one does not wait for it again while nothing is added.
    fn accept(&self, standing: &Standing) {
        if standing.excused {
            *self
                .inner
                .accepted
                .lock()
                .expect("coordinator accepted mutex poisoned") = Some(standing.seen);
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::borrow::ToOwned;
    use alloc::boxed::Box;
    use alloc::vec;
    use core::any::Any;
    use core::iter;
    use std::sync::{Mutex, mpsc};
    use std::thread;

    use tokio::runtime::Builder;

    use super::*;
    use crate::testing::coordinator::{
        Delivered, HarnessScope, PipelinePublish, in_harness_scope, paired, publishing_to,
    };
    use crate::testing::hooks::Within;
    use crate::{HandlerResult, OutgoingMessage, RawMessage};

    /// Subject matching where `*` stands for one dot-separated token.
    fn matches(pattern: &str, destination: &str) -> bool {
        let mut pattern = pattern.split('.');
        let mut subject = destination.split('.');
        loop {
            match (pattern.next(), subject.next()) {
                (None, None) => return true,
                (Some(token), Some(part)) if token == "*" || token == part => {}
                _ => return false,
            }
        }
    }

    /// A broker that delivers to every subscription whose pattern matches, as NATS does.
    fn fan_out(destination: &str, subscriptions: &[&str]) -> Vec<usize> {
        (0..subscriptions.len())
            .filter(|&position| matches(subscriptions[position], destination))
            .collect()
    }

    fn exact(destination: &str, subscriptions: &[&str]) -> Vec<usize> {
        (0..subscriptions.len())
            .filter(|&position| subscriptions[position] == destination)
            .collect()
    }

    /// One acknowledged delivery through `subscription`.
    fn handled(subscription: &LiveSubscription) -> Record {
        Record {
            scope_id: subscription.scope_id,
            subscription: subscription.id,
            name: subscription.name.clone(),
            deliveries: vec![Delivered {
                raw: Bytes::from_static(b"{}"),
                value: None,
                settle: Some(HandlerResult::Ack),
            }],
            panicked: false,
            decode_failed: false,
        }
    }

    /// East routes with `east`, west with `west`.
    fn brokers_routing(
        east: fn(&str, &[&str]) -> Vec<usize>,
        west: fn(&str, &[&str]) -> Vec<usize>,
    ) -> impl Fn(usize, &str, &[&str]) -> Vec<usize> + Sync {
        move |scope_id, destination, subscriptions| {
            if scope_id == 0 {
                east(destination, subscriptions)
            } else {
                west(destination, subscriptions)
            }
        }
    }

    /// The subscriptions of an app, as `(broker scope, name)` in mount order, each with the
    /// identity its position gives it.
    fn mounted(subscriptions: &[(usize, &str)]) -> Vec<LiveSubscription> {
        subscriptions
            .iter()
            .enumerate()
            .map(|(id, (scope_id, name))| LiveSubscription {
                id,
                scope_id: *scope_id,
                name: (*name).to_owned(),
            })
            .collect()
    }

    /// Two connected brokers, standing for two registrations of one app: what a paired
    /// publisher's origin names.
    struct Brokers {
        east: Box<u8>,
        west: Box<u8>,
    }

    impl Brokers {
        fn new() -> Self {
            Self {
                east: Box::new(0),
                west: Box::new(1),
            }
        }

        /// A coordinator that knows `east` as the registration at 0 and `west` as the one at 1.
        fn coordinator(&self) -> Coordinator {
            let coordinator = Coordinator::new(16);
            let registrations: [&(dyn Any + Send + Sync); 2] = [&*self.east, &*self.west];
            coordinator.locate(registrations);
            coordinator
        }
    }

    /// Publishes to `name` through a publisher paired against `broker`, from a dispatch of the
    /// registration at `consuming`, and reports the broker took it: the path a reply or an `Out`
    /// slot takes.
    async fn send(coordinator: &Coordinator, consuming: usize, broker: &u8, name: &str) {
        let ((), origin) = paired(broker, async {}).await;
        in_harness_scope(
            Some(HarnessScope::new(coordinator.clone(), consuming, 0)),
            publishing_to(origin, async {
                let msg: OutgoingMessage<'_> = OutgoingMessage::new(name, b"{}".as_slice());
                PipelinePublish::capture::<_, ()>(&msg, None).sent().await;
            }),
        )
        .await;
    }

    #[tokio::test]
    async fn a_pattern_subscription_is_owed_what_its_pattern_reaches() {
        let brokers = Brokers::new();
        let coordinator = brokers.coordinator();
        let routing = brokers_routing(fan_out, exact);
        let subscriptions = mounted(&[(0, "orders.*")]);
        send(&coordinator, 0, &brokers.east, "orders.eu").await;
        send(&coordinator, 0, &brokers.east, "audit").await;

        let owed = coordinator
            .standing(&subscriptions, &routing, None)
            .owed
            .expect("the publish to orders.eu is owed to orders.*");
        assert_eq!(
            (owed.subscription.as_str(), owed.handled, owed.expected),
            ("orders.*", 0, 1),
        );

        coordinator.record(handled(&subscriptions[0]));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none()
        );
    }

    /// A publish is owed on the broker its publisher was paired against, not on the broker that
    /// holds the handler which published it.
    #[tokio::test]
    async fn a_publish_is_owed_on_the_broker_it_was_paired_against() {
        let brokers = Brokers::new();
        let coordinator = brokers.coordinator();
        let routing = brokers_routing(exact, exact);
        let subscriptions = mounted(&[(0, "orders"), (1, "orders")]);
        // A handler on east holding a publisher paired against west publishes to west.
        send(&coordinator, 0, &brokers.west, "orders").await;
        let owed = coordinator
            .standing(&subscriptions, &routing, None)
            .owed
            .expect("west's subscription is owed the publish");
        assert_eq!((owed.handled, owed.expected), (0, 1));

        // A delivery on east, the broker that holds the publisher, is not the one it owes.
        coordinator.record(handled(&subscriptions[0]));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_some()
        );

        coordinator.record(handled(&subscriptions[1]));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none()
        );
        assert_eq!(coordinator.published(1, "orders").len(), 1);
        assert!(coordinator.published(0, "orders").is_empty());
    }

    #[tokio::test]
    async fn a_wildcard_and_exact_names_on_two_brokers_are_owed_apart() {
        const EACH: usize = 200;
        let brokers = Brokers::new();
        let coordinator = brokers.coordinator();
        let routing = brokers_routing(fan_out, exact);
        let subscriptions = mounted(&[(0, "orders.*"), (1, "orders.eu"), (1, "orders.us")]);
        for _ in 0..EACH {
            send(&coordinator, 0, &brokers.west, "orders.eu").await;
            send(&coordinator, 1, &brokers.east, "orders.us").await;
        }
        for _ in 0..EACH - 1 {
            coordinator.record(handled(&subscriptions[1]));
            coordinator.record(handled(&subscriptions[0]));
        }
        coordinator.record(handled(&subscriptions[1]));
        let owed = coordinator
            .standing(&subscriptions, &routing, None)
            .owed
            .expect("the last us is still on its way to the wildcard");
        assert_eq!(
            (owed.subscription.as_str(), owed.handled, owed.expected),
            ("orders.*", EACH - 1, EACH),
        );

        coordinator.record(handled(&subscriptions[0]));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none()
        );
    }

    #[tokio::test]
    async fn overlapping_subscriptions_owe_what_their_broker_delivers_to_each() {
        let brokers = Brokers::new();
        let coordinator = brokers.coordinator();
        let routing = brokers_routing(fan_out, exact);
        let subscriptions = mounted(&[
            (0, "orders.*"),
            (0, "orders.eu"),
            (1, "orders.eu"),
            (1, "orders.us"),
        ]);
        // Both go to east, which delivers eu to both of its subscriptions and us to the wildcard.
        send(&coordinator, 0, &brokers.east, "orders.eu").await;
        send(&coordinator, 0, &brokers.east, "orders.us").await;
        coordinator.record(handled(&subscriptions[0]));
        coordinator.record(handled(&subscriptions[1]));
        let owed = coordinator
            .standing(&subscriptions, &routing, None)
            .owed
            .expect("the wildcard is owed both publishes");
        assert_eq!(
            (owed.subscription.as_str(), owed.handled, owed.expected),
            ("orders.*", 1, 2),
        );

        coordinator.record(handled(&subscriptions[0]));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_publisher_the_runtime_did_not_pair_is_not_awaited() {
        let brokers = Brokers::new();
        let coordinator = brokers.coordinator();
        let routing = brokers_routing(exact, exact);
        let subscriptions = mounted(&[(0, "orders")]);
        in_harness_scope(Some(HarnessScope::new(coordinator.clone(), 0, 0)), async {
            let msg: OutgoingMessage<'_> = OutgoingMessage::new("orders", b"{}".as_slice());
            PipelinePublish::capture::<_, ()>(&msg, None).sent().await;
        })
        .await;
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none()
        );
        assert!(coordinator.published(0, "orders").is_empty());
    }

    /// A handler publishes and finishes while a settle reads what is owed: the settle must not
    /// pair the publishes it read before the handler ran with the records it read after, or it
    /// returns without the subscription the handler's publish is owed to.
    #[test]
    fn a_publish_made_while_owed_is_read_is_not_missed() {
        const ROUNDS: usize = 3000;
        let routing = |_: usize, destination: &str, names: &[&str]| -> Vec<usize> {
            exact(destination, names)
        };
        for round in 0..ROUNDS {
            let coordinator = Coordinator::new(16);
            let subscriptions = mounted(&[(0, "inbox"), (0, "orders")]);
            // The test's publish to the relay is recorded; the relay has not run yet.
            let started = coordinator.test_publish_started();
            drop(coordinator.record_published(
                0,
                RawMessage::new("inbox", b"{}".as_slice()),
                started,
            ));
            let relay = {
                let coordinator = coordinator.clone();
                let relay_subscription = subscriptions[0].clone();
                let orders = subscriptions[1].clone();
                thread::spawn(move || {
                    coordinator.enqueued();
                    let started = coordinator.test_publish_started();
                    // The relay's publish to `orders`, recorded before the relay is recorded.
                    drop(coordinator.record_published(
                        0,
                        RawMessage::new("orders", b"{}".as_slice()),
                        started,
                    ));
                    coordinator.record(handled(&relay_subscription));
                    coordinator.consumed();
                    // The slow subscription takes its time, as a buffered one does.
                    thread::yield_now();
                    coordinator.enqueued();
                    thread::sleep(Duration::from_micros(300));
                    coordinator.record(handled(&orders));
                    coordinator.consumed();
                })
            };
            while !relay.is_finished() {
                // The inbox is owed a handled delivery, so a settle that finds nothing owed read
                // the relay as handled, and the relay's publish then owes `orders` a delivery.
                if coordinator
                    .standing(&subscriptions, &routing, None)
                    .owed
                    .is_none()
                {
                    let orders_handled =
                        coordinator.with_records(0, "orders", Within::ALL, |records| records.len());
                    assert_eq!(
                        orders_handled, 1,
                        "round {round}: settled before `orders` handled the relay's publish",
                    );
                }
                // The relay takes the same locks, and a read that never lets go starves it.
                thread::yield_now();
            }
            relay.join().expect("the relay thread finishes");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_requeue_is_given_up_only_once_every_publish_is_handled() {
        let coordinator = Coordinator::new(16);
        let subscriptions = mounted(&[(0, "orders")]);
        let routing = |_: usize, destination: &str, names: &[&str]| exact(destination, names);
        let started = coordinator.test_publish_started();
        drop(coordinator.record_published(0, RawMessage::new("orders", b"{}".as_slice()), started));
        coordinator.expect_requeue(subscriptions[0].id);
        let deadline = REQUEUE_GRACE * 2;

        let owed = coordinator
            .settle_live(&subscriptions, &routing, deadline)
            .await;
        assert!(
            matches!(
                owed,
                Err(TestError::NotSettled {
                    handled: 0,
                    expected: 1,
                    ..
                })
            ),
            "{owed:?}"
        );

        coordinator.record(handled(&subscriptions[0]));
        coordinator
            .settle_live(&subscriptions, &routing, deadline)
            .await
            .expect("the requeue alone is given up");
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none(),
            "the requeue given up is still owed",
        );
    }

    // A refused batch element is noted and not recorded. Retried, it is owed once more until its
    // redelivery is noted in turn.
    #[tokio::test(start_paused = true)]
    async fn a_refused_element_is_handled_for_the_wait_alone() {
        let coordinator = Coordinator::new(16);
        let subscriptions = mounted(&[(0, "orders")]);
        let routing = |_: usize, destination: &str, names: &[&str]| exact(destination, names);
        let started = coordinator.test_publish_started();
        drop(coordinator.record_published(0, RawMessage::new("orders", b"{}".as_slice()), started));
        coordinator.note_refused(subscriptions[0].id, iter::once(Bytes::from_static(b"{}")));
        coordinator.expect_requeue(subscriptions[0].id);

        let owed = coordinator.standing(&subscriptions, &routing, None).owed;
        let owed = owed.expect("the redelivery is owed");
        assert_eq!((owed.handled, owed.expected), (1, 2));

        coordinator.note_refused(subscriptions[0].id, iter::once(Bytes::from_static(b"{}")));
        assert!(
            coordinator
                .standing(&subscriptions, &routing, None)
                .owed
                .is_none(),
            "both deliveries were settled",
        );
        let recorded = coordinator.with_records(0, "orders", Within::ALL, |records| records.len());
        assert_eq!(recorded, 0, "no call is recorded");
    }

    #[tokio::test(start_paused = true)]
    async fn a_deadline_inside_the_grace_gives_no_requeue_up() {
        let coordinator = Coordinator::new(16);
        let subscriptions = mounted(&[(0, "orders")]);
        let routing = |_: usize, destination: &str, names: &[&str]| exact(destination, names);
        coordinator.expect_requeue(subscriptions[0].id);

        let owed = coordinator
            .settle_live(&subscriptions, &routing, REQUEUE_GRACE / 2)
            .await;
        assert!(
            matches!(
                owed,
                Err(TestError::NotSettled {
                    handled: 0,
                    expected: 1,
                    ..
                })
            ),
            "{owed:?}"
        );
    }

    /// The delivery came round and was requeued again between the end of the wait and the read
    /// that gives up: the new requeue has not had its grace.
    #[tokio::test(start_paused = true)]
    async fn a_requeue_made_after_the_quiet_is_not_given_up() {
        let coordinator = Coordinator::new(16);
        let subscriptions = mounted(&[(0, "orders")]);
        let routing = |_: usize, destination: &str, names: &[&str]| exact(destination, names);
        coordinator.expect_requeue(subscriptions[0].id);
        time::advance(REQUEUE_GRACE).await;
        coordinator.record(handled(&subscriptions[0]));
        coordinator.expect_requeue(subscriptions[0].id);

        // The read after a quiet wait that saw everything the log holds by now.
        let give_up = || {
            let seen = coordinator.standing(&subscriptions, &routing, None).seen;
            coordinator
                .standing(&subscriptions, &routing, Some(seen))
                .owed
        };
        assert!(give_up().is_some(), "the new requeue was given up at once");
        time::advance(REQUEUE_GRACE).await;
        assert!(give_up().is_none(), "the requeue has had its grace");
    }

    #[test]
    fn a_dispatch_that_publishes_and_ends_while_the_state_is_read_is_waited_for() {
        enum Seen {
            Reading,
            Publish,
            Returned { settled: bool, orders: usize },
        }
        let coordinator = Coordinator::new(16);
        let subscriptions = mounted(&[(0, "inbox"), (0, "orders")]);
        // The relay has recorded its call and is still running.
        let started = coordinator.test_publish_started();
        drop(coordinator.record_published(0, RawMessage::new("inbox", b"{}".as_slice()), started));
        coordinator.enqueued();
        coordinator.record(handled(&subscriptions[0]));

        let (events, seen) = mpsc::channel();
        let (resume, resumed) = mpsc::channel::<()>();
        let resumed = Mutex::new(Some(resumed));
        let settle = {
            let coordinator = coordinator.clone();
            let subscriptions = subscriptions.clone();
            thread::spawn(move || {
                // Stops the first read where the publishes are being routed.
                let routing = |_: usize, destination: &str, names: &[&str]| -> Vec<usize> {
                    if destination == "orders" {
                        let _ = events.send(Seen::Publish);
                        return exact(destination, names);
                    }
                    let first = resumed.lock().expect("not poisoned").take();
                    if let Some(resumed) = first {
                        events.send(Seen::Reading).expect("the test listens");
                        resumed.recv().expect("the test resumes the read");
                    }
                    exact(destination, names)
                };
                let settled = Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("a runtime")
                    .block_on(coordinator.settle_live(
                        &subscriptions,
                        &routing,
                        Duration::from_secs(30),
                    ))
                    .is_ok();
                let orders =
                    coordinator.with_records(0, "orders", Within::ALL, |records| records.len());
                let _ = events.send(Seen::Returned { settled, orders });
            })
        };

        assert!(matches!(seen.recv(), Ok(Seen::Reading)));
        // A read that takes the redeliveries after the publishes is held there until the relay
        // has ended. A read that already holds them keeps the relay's publish out until it is done.
        let redeliveries = coordinator.inner.redeliveries.try_lock();
        resume.send(()).expect("the settle waits");
        let started = coordinator.test_publish_started();
        drop(coordinator.record_published(0, RawMessage::new("orders", b"{}".as_slice()), started));
        coordinator.consumed();
        drop(redeliveries);

        let mut next = seen.recv().expect("the settle reports");
        if matches!(next, Seen::Publish) {
            coordinator.enqueued();
            coordinator.record(handled(&subscriptions[1]));
            coordinator.consumed();
            while matches!(next, Seen::Publish) {
                next = seen.recv().expect("the settle reports");
            }
        }
        let Seen::Returned { settled, orders } = next else {
            panic!("the first read is stopped once");
        };
        assert!(settled, "the settle ran out of time");
        assert_eq!(
            orders, 1,
            "settled before `orders` handled the relay's publish"
        );
        settle.join().expect("the settle thread finishes");
    }
}
