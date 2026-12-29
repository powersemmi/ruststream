//! Integration test for the Prometheus metrics layer (consume + publish paths).
//!
//! The subject is the exporter's output, so the assertions stay on the exported text; the handler
//! side rides the harness, whose injection settles the whole dispatch - the metric recording
//! included - before it returns.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common;

use common::Order;

use ruststream::memory::prelude::*;
use ruststream::metrics::Metrics;
use ruststream::testing::TestApp;

#[subscriber("pings")]
async fn ping(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consume_metrics_are_recorded() {
    let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();

    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(metrics.consume_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(ping));
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to("pings")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("pings")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    let text = metrics.export().unwrap();
    assert!(text.contains(r#"ruststream_messages_consumed_total{name="pings",status="ack"}"#));
    assert!(text.contains("ruststream_consume_duration_seconds"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consume_metrics_are_recorded_through_a_router() {
    let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();

    // The consume layer rides a Router (via `Router::layer`) and must still reach the
    // router-mounted handler, whose concrete type the router hides. That works only because
    // `MetricsLayer` implements `BlanketLayer`.
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include_router(Router::new().layer(metrics.consume_layer()).include(ping))
    });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to("pings")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("pings")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    let text = metrics.export().unwrap();
    assert!(text.contains(r#"ruststream_messages_consumed_total{name="pings",status="ack"}"#));
}

mod publish {
    use std::error::Error;

    use allocation_counter::measure;

    use super::common::{Req, Resp};
    use crate::bare_queue::BarePublish;
    use ruststream::memory::prelude::*;
    use ruststream::metrics::Metrics;
    use ruststream::runtime::{
        BarePublishLayer, Outgoing as WireOutgoing, PublishLayer, PublishNext, PublishPipeline,
    };
    use ruststream::testing::TestApp;
    use ruststream::{Outgoing, Serialized};
    use tokio::runtime::Builder;

    #[subscriber("requests", reply("responses"))]
    async fn reply(req: &Req) -> Resp {
        Resp { n: req.n }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn publish_metrics_are_recorded() {
        let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();

        let egress = MemoryBroker::new().bindable();
        let egress_pub = egress.bind(Publish);
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .publish_layer(metrics.publish_layer())
            .with_broker_labeled("egress", egress, |b| b)
            .with_broker_labeled("ingress", MemoryBroker::new(), |b| {
                b.include(reply).out(Reply, egress_pub)
            });
        let tb = TestApp::start(app).await.expect("startup failed");

        tb.broker_named("ingress")
            .message(&Req { n: 7 })
            .to("requests")
            .publish()
            .await
            .expect("publish failed");
        tb.broker_named("egress")
            .published::<Resp>("responses")
            .assert_called_once()
            .with(&Resp { n: 7 });

        let text = metrics.export().unwrap();
        assert!(
            text.contains(r#"ruststream_messages_published_total{name="responses",status="ok"}"#)
        );
    }

    #[subscriber("bare.requests", reply("bare.responses"))]
    async fn reply_bare(req: &Req) -> Resp {
        Resp { n: req.n }
    }

    /// The layer as one that writes no header.
    const fn bare<Layer: BarePublishLayer>(layer: Layer) -> Layer {
        layer
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn publish_metrics_count_replies_with_headers_and_without() {
        let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .publish_layer(bare(metrics.publish_layer()))
            .with_broker(MemoryBroker::new(), |b| {
                b.include(reply).include(reply_bare).out(Reply, BarePublish)
            });
        let tb = TestApp::start(app).await.expect("startup failed");

        for to in ["requests", "bare.requests"] {
            tb.message(&Req { n: 7 })
                .to(to)
                .publish()
                .await
                .expect("publish failed");
        }

        let broker = tb.broker::<MemoryBroker>();
        let text = metrics.export().unwrap();
        for name in ["responses", "bare.responses"] {
            broker
                .published::<Resp>(name)
                .assert_called_once()
                .with(&Resp { n: 7 });
            let line =
                format!(r#"ruststream_messages_published_total{{name="{name}",status="ok"}} 1"#);
            assert!(text.contains(&line), "{text}");
        }
    }

    /// A reply that carries its own bytes.
    #[derive(Outgoing, Serialized)]
    struct Export(Vec<u8>);

    #[subscriber("exports.requests", reply("exports"))]
    async fn export(req: &Req) -> Export {
        Export(req.n.to_string().into_bytes())
    }

    #[subscriber("refused.requests", reply("refused.exports"))]
    async fn export_refused(req: &Req) -> Export {
        Export(req.n.to_string().into_bytes())
    }

    /// Refuses every publish to a `refused.` destination.
    #[derive(Clone)]
    struct Refuse;

    impl PublishLayer for Refuse {
        async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
            &'a self,
            out: &'a mut WireOutgoing<'_>,
            next: PublishNext<'a, N, P>,
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            if out.name().starts_with("refused.") {
                return Err("refused".into());
            }
            next.run(out).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn publish_metrics_count_a_reply_with_ready_bytes_and_a_refused_one() {
        let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .publish_layer(Refuse)
            .publish_layer(metrics.publish_layer())
            .with_broker(MemoryBroker::new(), |b| {
                b.include(export).include(export_refused)
            });
        let tb = TestApp::start(app).await.expect("startup failed");

        for to in ["exports.requests", "refused.requests"] {
            tb.message(&Req { n: 7 })
                .to(to)
                .publish()
                .await
                .expect("publish failed");
        }

        tb.broker::<MemoryBroker>()
            .published::<Req>("exports")
            .assert_called_once();
        let text = metrics.export().unwrap();
        for line in [
            r#"ruststream_messages_published_total{name="exports",status="ok"} 1"#,
            r#"ruststream_messages_published_total{name="refused.exports",status="error"} 1"#,
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
    }

    /// A service's own layer around the metrics layer, calling it as a method with every trait of
    /// the runtime in scope.
    mod wrapped {
        use std::error::Error;

        use ruststream::Publisher;
        use ruststream::memory::MemoryBroker;
        use ruststream::metrics::{Metrics, MetricsPublish};
        use ruststream::runtime::*;
        use ruststream::testing::TestApp;

        use super::reply;
        use crate::common::{Req, Resp};

        #[derive(Clone)]
        struct Wrapped(MetricsPublish);

        impl PublishLayer for Wrapped {
            async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
                &'a self,
                out: &'a mut Outgoing<'_>,
                next: PublishNext<'a, N, P>,
            ) -> Result<(), Box<dyn Error + Send + Sync>> {
                self.0.on_publish(out, next).await
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_wrapped_metrics_layer_counts_the_publish() {
            let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();
            let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
                .publish_layer(Wrapped(metrics.publish_layer()))
                .with_broker(MemoryBroker::new(), |b| b.include(reply));
            let tb = TestApp::start(app).await.expect("startup failed");

            tb.message(&Req { n: 7 })
                .to("requests")
                .publish()
                .await
                .expect("publish failed");

            tb.broker::<MemoryBroker>()
                .published::<Resp>("responses")
                .assert_called_once()
                .with(&Resp { n: 7 });
            let text = metrics.export().unwrap();
            assert!(
                text.contains(
                    r#"ruststream_messages_published_total{name="responses",status="ok"} 1"#
                ),
                "{text}"
            );
        }
    }

    /// Drives `rounds` request/reply rounds through the harness: each one a delivery to `reply`
    /// and the answer it publishes.
    async fn request_rounds(tb: &TestApp<()>, rounds: u32) {
        for n in 0..rounds {
            tb.message(&Req { n })
                .to("requests")
                .publish()
                .await
                .expect("publish failed");
        }
    }

    /// The allocations this thread makes over 32 request/reply rounds of `app`, after a warm-up
    /// that pays every first time: the registry's series per label set, the harness's buffers.
    ///
    /// Every task runs on this thread's own runtime, so the count holds the whole dispatch and
    /// the tests the harness runs beside this one do not enter it.
    fn steady_allocations<A: App<State = ()>>(app: A) -> u64 {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime builds");
        let tb = runtime
            .block_on(TestApp::start(app))
            .expect("harness start failed");
        runtime.block_on(request_rounds(&tb, 8));
        let counted = measure(|| runtime.block_on(request_rounds(&tb, 32)));
        runtime
            .block_on(tb.shutdown())
            .expect("graceful shutdown failed");
        counted.count_total
    }

    /// The metrics cost a delivery and its reply no allocation: the series of a name are resolved
    /// once and reused, so a service with the layers allocates exactly what one without them does.
    #[test]
    fn the_metrics_allocate_nothing_per_message() {
        let metrics = Metrics::with_registry(prometheus::Registry::new()).unwrap();

        let bare = steady_allocations(
            RustStream::new(AppInfo::new("svc", "0.1.0"))
                .with_broker(MemoryBroker::new(), |b| b.include(reply)),
        );
        let recorded = steady_allocations(
            RustStream::new(AppInfo::new("svc", "0.1.0"))
                .layer(metrics.consume_layer())
                .publish_layer(metrics.publish_layer())
                .with_broker(MemoryBroker::new(), |b| b.include(reply)),
        );
        assert_eq!(
            recorded, bare,
            "32 recorded rounds allocate {recorded} times, the same rounds unrecorded {bare}",
        );
    }
}
