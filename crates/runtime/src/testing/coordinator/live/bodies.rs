//! The bodies of a live settle: what reached each subscription, and what of the publishes it
//! awaits has not.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use ruststream_core::__alloc::bytes::Bytes;

use super::{LiveSubscription, Record};

/// The bodies each subscription has handled, in `subscriptions` order: those its handler got and
/// those of the batch elements settled without it.
pub(super) fn came<'a>(
    records: &'a [Record],
    refused: &'a BTreeMap<usize, Vec<Bytes>>,
    subscriptions: &[LiveSubscription],
) -> Vec<Vec<&'a [u8]>> {
    // Counted by identity, not by name: two subscriptions reporting one name each owe the
    // publish, and one handling it settles nothing for the other.
    subscriptions
        .iter()
        .map(|subscription| {
            records
                .iter()
                .filter(|record| record.subscription == subscription.id)
                .flat_map(|record| record.deliveries.iter().map(|delivered| &delivered.raw))
                .chain(refused.get(&subscription.id).into_iter().flatten())
                .map(|body| &**body)
                .collect()
        })
        .collect()
}

/// How many of the bodies `awaited` have not come often enough, and whether a delivery has a body
/// none of them is, which may be one of them changed on the way.
pub(super) fn missing_bodies(awaited: &[&[u8]], came: &[&[u8]]) -> (usize, bool) {
    // Deliveries mostly come in the order of the publishes, the last of them still on their way,
    // and then nothing is collected.
    let in_order = awaited
        .iter()
        .zip(came)
        .take_while(|(awaited, came)| awaited == came)
        .count();
    if in_order == awaited.len() {
        return (0, false);
    }
    if in_order == came.len() {
        return (awaited.len() - in_order, false);
    }
    let mut short: BTreeMap<&[u8], usize> = BTreeMap::new();
    for body in awaited {
        *short.entry(body).or_default() += 1;
    }
    let mut unknown = false;
    for body in came {
        match short.get_mut(body) {
            Some(left) => *left = left.saturating_sub(1),
            None => unknown = true,
        }
    }
    (short.values().sum(), unknown)
}

#[cfg(test)]
mod tests {
    use alloc::borrow::ToOwned;
    use alloc::vec;
    use core::any::Any;
    use core::ops::Range;
    use core::time::Duration;

    use proptest::collection::vec as list;
    use proptest::option;
    use proptest::prelude::*;
    use tokio::runtime::Builder;
    use tokio::time;
    use tokio::time::Instant;

    use super::*;
    use crate::testing::TestError;
    use crate::testing::coordinator::{
        Coordinator, Delivered, HarnessScope, PipelinePublish, in_harness_scope, paired,
        publishing_to,
    };
    use crate::{HandlerResult, OutgoingMessage, RawMessage};

    const DEADLINE: Duration = Duration::from_secs(10);
    const QUIET: Duration = Duration::from_secs(1);

    fn routing(_: usize, destination: &str, names: &[&str]) -> Vec<usize> {
        (0..names.len())
            .filter(|&position| names[position] == destination)
            .collect()
    }

    fn orders() -> [LiveSubscription; 1] {
        [LiveSubscription {
            id: 0,
            scope_id: 0,
            name: "orders".to_owned(),
        }]
    }

    fn publish(coordinator: &Coordinator, body: &[u8]) {
        let started = coordinator.test_publish_started();
        drop(coordinator.record_published(0, RawMessage::new("orders", body.to_vec()), started));
    }

    fn deliver(coordinator: &Coordinator, body: &[u8]) {
        coordinator.record(Record {
            scope_id: 0,
            subscription: 0,
            name: "orders".to_owned(),
            deliveries: vec![Delivered {
                raw: Bytes::copy_from_slice(body),
                value: None,
                settle: Some(HandlerResult::Ack),
            }],
            panicked: false,
            decode_failed: false,
        });
    }

    /// Publishes a retry copy of `body`, as the runtime does.
    async fn copy(coordinator: &Coordinator, body: &[u8]) {
        let broker = 0_u8;
        let registrations: [&(dyn Any + Send + Sync); 1] = [&broker];
        coordinator.locate(registrations);
        let ((), origin) = paired(&broker, async {}).await;
        in_harness_scope(
            Some(HarnessScope::new(coordinator.clone(), 0, 0)),
            publishing_to(origin, async {
                let msg: OutgoingMessage<'_> = OutgoingMessage::new("orders", body);
                PipelinePublish::capture::<_, ()>(&msg, None)
                    .of_copy(true)
                    .sent()
                    .await;
            }),
        )
        .await;
    }

    /// Settles, and reports how long it took.
    async fn settle(
        coordinator: &Coordinator,
        deadline: Duration,
    ) -> (Result<(), TestError>, Duration) {
        let started = Instant::now();
        let settled = coordinator.settle_live(&orders(), &routing, deadline).await;
        (settled, started.elapsed())
    }

    fn numbers(settled: Result<(), TestError>) -> (usize, usize) {
        match settled {
            Err(TestError::NotSettled {
                handled, expected, ..
            }) => (handled, expected),
            other => panic!("expected NotSettled, got {other:?}"),
        }
    }

    #[test]
    fn a_body_is_short_by_the_publishes_nothing_with_it_reached() {
        let (a, b, x): (&[u8], &[u8], &[u8]) = (b"a", b"b", b"x");
        assert_eq!(missing_bodies(&[a, b], &[a, b, x]), (0, false));
        assert_eq!(missing_bodies(&[a, b, b], &[a]), (2, false));
        assert_eq!(missing_bodies(&[a, b], &[b, a]), (0, false));
        assert_eq!(missing_bodies(&[a, b], &[a, a]), (1, false));
        assert_eq!(missing_bodies(&[a, a, b], &[a]), (2, false));
        assert_eq!(missing_bodies(&[a, b], &[a, x]), (1, true));
    }

    // Two elements with one body are two deliveries of that body, not one of each publish.
    #[test]
    fn a_refused_element_is_compared_by_its_body() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        publish(&coordinator, b"b");
        let refused = [Bytes::from_static(b"b"), Bytes::from_static(b"b")];
        coordinator.note_refused(0, refused.into_iter());

        let lost = coordinator
            .standing(&orders(), &routing, None)
            .lost
            .expect("nothing reached the publish of a");
        assert_eq!((lost.handled, lost.expected), (2, 3));
    }

    // The count is met: a requeue came back, or a delivery was repeated.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_has_not_come_is_waited_for_to_the_deadline() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        publish(&coordinator, b"b");
        deliver(&coordinator, b"a");
        coordinator.expect_requeue(0);
        deliver(&coordinator, b"a");

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        assert_eq!(numbers(settled), (2, 3));
        assert_eq!(took, DEADLINE);
    }

    // Two requeues are out and one delivery was repeated, so the count alone would let both go.
    #[tokio::test(start_paused = true)]
    async fn a_requeue_is_not_given_up_while_a_body_is_missing() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        publish(&coordinator, b"b");
        for _ in 0..2 {
            deliver(&coordinator, b"a");
            coordinator.expect_requeue(0);
        }
        let late = tokio::spawn({
            let coordinator = coordinator.clone();
            async move {
                time::sleep(QUIET * 3).await;
                coordinator.enqueued();
                deliver(&coordinator, b"b");
                coordinator.consumed();
            }
        });

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("the late body came");
        // The second requeue gets its own quiet second, counted from the late delivery.
        assert_eq!(took, QUIET * 4);
        late.await.expect("the delivery task finishes");
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_may_have_changed_waits_one_quiet_second_once() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("the count is met");
        assert_eq!(took, QUIET);

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("nothing was added");
        assert_eq!(took, Duration::ZERO);

        publish(&coordinator, b"b");
        deliver(&coordinator, b"y");
        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("the count is met");
        assert_eq!(took, QUIET);
    }

    // One quiet second gives the requeue up and takes the body, and neither is waited for again.
    #[tokio::test(start_paused = true)]
    async fn a_changed_body_whose_requeue_was_dropped_waits_one_quiet_second_once() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");
        coordinator.expect_requeue(0);

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("the requeue is given up");
        assert_eq!(took, QUIET);

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("nothing was added");
        assert_eq!(took, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_deadline_inside_the_quiet_leaves_the_verdict_to_the_count() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");

        let deadline = QUIET / 2;
        let (settled, took) = settle(&coordinator, deadline).await;
        settled.expect("the count is met");
        assert_eq!(took, deadline);

        let (settled, took) = settle(&coordinator, deadline).await;
        settled.expect("nothing was added");
        assert_eq!(took, Duration::ZERO);
    }

    // The count alone would have ended this settle before the copy was made.
    #[tokio::test(start_paused = true)]
    async fn a_count_met_while_a_body_was_waited_for_stands_at_the_deadline() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");
        let late = tokio::spawn({
            let coordinator = coordinator.clone();
            async move {
                time::sleep(QUIET / 2).await;
                copy(&coordinator, b"x").await;
            }
        });

        let (settled, took) = settle(&coordinator, DEADLINE).await;
        settled.expect("the count was met before the copy");
        assert_eq!(took, DEADLINE);
        late.await.expect("the copy task finishes");
    }

    // The count was met for a moment, before a publish to another subscription that never comes.
    #[tokio::test(start_paused = true)]
    async fn a_publish_lost_after_the_count_was_met_is_named_at_the_deadline() {
        let coordinator = Coordinator::new(16);
        let [orders] = orders();
        let audit = LiveSubscription {
            id: 1,
            scope_id: 0,
            name: "audit".to_owned(),
        };
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");
        let late = tokio::spawn({
            let coordinator = coordinator.clone();
            async move {
                time::sleep(QUIET / 2).await;
                let started = coordinator.test_publish_started();
                let message = RawMessage::new("audit", b"b".to_vec());
                drop(coordinator.record_published(0, message, started));
            }
        });

        let settled = coordinator
            .settle_live(&[orders, audit], &routing, DEADLINE)
            .await;
        assert!(
            matches!(
                &settled,
                Err(TestError::NotSettled {
                    subscription: Some(name),
                    handled: 0,
                    expected: 1,
                    ..
                }) if name == "audit"
            ),
            "{settled:?}"
        );
        late.await.expect("the publish task finishes");
    }

    // A delivery was recorded between the end of the wait and the read that takes the body.
    #[test]
    fn a_changed_body_is_not_taken_once_the_logs_moved_after_the_quiet() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        deliver(&coordinator, b"x");
        let quiet = coordinator.standing(&orders(), &routing, None).seen;
        assert!(
            coordinator
                .standing(&orders(), &routing, Some(quiet))
                .passed
        );

        deliver(&coordinator, b"y");
        assert!(
            !coordinator
                .standing(&orders(), &routing, Some(quiet))
                .passed
        );
    }

    // A changed body that equals another publish's body reads as a duplicate of that one.
    #[tokio::test(start_paused = true)]
    async fn a_changed_body_that_equals_another_publish_ends_not_settled() {
        let coordinator = Coordinator::new(16);
        publish(&coordinator, b"a");
        publish(&coordinator, b"b");
        deliver(&coordinator, b"b");
        deliver(&coordinator, b"b");

        let (settled, _) = settle(&coordinator, DEADLINE).await;
        assert_eq!(numbers(settled), (2, 3));
    }

    /// What follows one delivery: nothing, or a retry and what comes of it.
    #[derive(Debug, Clone)]
    enum Retry {
        None,
        /// The broker's requeue, delivered again or dropped.
        Requeue(Again),
        /// The runtime's copy, delivered or lost.
        Copy(Again),
    }

    /// Whether the message of a retry reaches the handler, and with which change of its body.
    #[derive(Debug, Clone, Copy)]
    enum Again {
        Lost,
        Came(Option<u8>),
    }

    impl Again {
        /// The body it arrives with, having been sent as `body`.
        fn arrives(self, body: u8) -> Option<u8> {
            match self {
                Self::Lost => None,
                Self::Came(changed) => Some(changed.unwrap_or(body)),
            }
        }
    }

    /// One delivery of a publish: the body it was changed to on the way, if it was, and the retry.
    type Attempt = (Option<u8>, Retry);

    /// The publishes of one subscription with their deliveries, and deliveries of messages the
    /// harness saw no publish of.
    #[derive(Debug, Clone)]
    struct Run {
        publishes: Vec<(u8, Vec<Attempt>)>,
        foreign: Vec<u8>,
    }

    /// Publishes have bodies 0 to 2; a body changed on the way is one of `changed`.
    fn run(deliveries: Range<usize>, changed: Range<u8>) -> BoxedStrategy<Run> {
        let change = || option::of(changed.clone());
        let retry = prop_oneof![
            Just(Retry::None),
            prop_oneof![Just(Again::Lost), change().prop_map(Again::Came)].prop_map(Retry::Requeue),
            prop_oneof![Just(Again::Lost), change().prop_map(Again::Came)].prop_map(Retry::Copy),
        ];
        let attempt = (change(), retry);
        (
            list((0..3_u8, list(attempt, deliveries)), 0..5),
            list(0..6_u8, 0..3),
        )
            .prop_map(|(publishes, foreign)| Run { publishes, foreign })
            .boxed()
    }

    /// What a run adds up to.
    struct Tallied {
        verdict: Result<(), TestError>,
        /// The verdict of the count alone: every delivery owed by a publish or a copy came. A
        /// requeue a broker dropped is given up.
        count_met: bool,
        /// A body is short and every delivery has a body some publish had.
        certainly_missing: bool,
    }

    async fn play(run: &Run) -> Tallied {
        let coordinator = Coordinator::new(16);
        let (mut awaited, mut came, mut owed) = (Vec::new(), Vec::new(), 0);
        for (body, attempts) in &run.publishes {
            let body = *body;
            publish(&coordinator, &[body]);
            awaited.push(body);
            owed += 1;
            for (changed, retry) in attempts {
                let delivered = changed.unwrap_or(body);
                deliver(&coordinator, &[delivered]);
                came.push(delivered);
                let again = match retry {
                    Retry::None => None,
                    Retry::Requeue(again) => {
                        coordinator.expect_requeue(0);
                        again.arrives(body)
                    }
                    Retry::Copy(again) => {
                        copy(&coordinator, &[delivered]).await;
                        owed += 1;
                        again.arrives(delivered)
                    }
                };
                if let Some(again) = again {
                    deliver(&coordinator, &[again]);
                    came.push(again);
                }
            }
        }
        for &body in &run.foreign {
            deliver(&coordinator, &[body]);
            came.push(body);
        }
        let times = |bodies: &[u8], body| {
            bodies
                .iter()
                .map(|&it| usize::from(it == body))
                .sum::<usize>()
        };
        let short = awaited
            .iter()
            .any(|&body| times(&awaited, body) > times(&came, body));
        let unknown = came.iter().any(|body| !awaited.contains(body));
        Tallied {
            verdict: settle(&coordinator, DEADLINE).await.0,
            count_met: came.len() >= owed,
            certainly_missing: short && !unknown,
        }
    }

    fn played(run: &Run) -> Tallied {
        Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("a runtime")
            .block_on(play(run))
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 2000,
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        // The bodies only add waiting: the count's verdict stands, except that a publish which
        // has certainly not come is an error.
        #[test]
        fn only_a_certainly_missing_body_fails_a_settle_the_count_passes(run in run(0..3, 0..6)) {
            let tallied = played(&run);
            prop_assert_eq!(
                tallied.verdict.is_ok(),
                tallied.count_met && !tallied.certainly_missing,
                "{:?}",
                tallied.verdict
            );
        }

        #[test]
        fn publishes_that_all_came_are_never_certainly_missing(run in run(1..3, 3..6)) {
            let tallied = played(&run);
            prop_assert!(!tallied.certainly_missing);
            prop_assert_eq!(tallied.verdict.is_ok(), tallied.count_met, "{:?}", tallied.verdict);
        }
    }
}
