# The broker contract, rule by rule

Each rule names the trait it concerns; the rustdoc of that trait is the reference, starting from the [`Broker`](https://docs.rs/ruststream/latest/ruststream/trait.Broker.html) hub. The conformance suites hold a crate to these rules.

- A broker is its own crate that depends on `ruststream` with `default-features = false` and the
  runner it serves, `features = ["tokio"]` (broker clients never go into core). Pre-1.0 the broker
  crate's version tracks the core minor line (core 0.8.x -> broker 0.8.x); breaking broker changes
  ship as a patch within the line.
- A broker that also serves a device without a heap is one crate with two variants. It still
  depends on the facade alone (`ruststream` with `default-features = false` and `embassy`; never
  `ruststream-core`) and has its own `alloc` feature that forwards `ruststream/alloc`. Features add
  up, so a build where another crate turned the framework's `alloc` on needs this crate's heap
  variant too: under `#[cfg(not(feature = "alloc"))]` a `compile_error!` inside
  `ruststream::if_heap_variant! { .. }` says so, and items only the heap variant has go inside the
  same macro. The device variant batches into `BatchVec`, builds errors as `Cause`, and reports
  through `ruststream::diagnostics::{warn, ..}`.
- The lifecycle is a ladder of consuming transitions, not a flag: `Broker::connect(self) ->
  Connected` and `ConnectedBroker::shutdown(self) -> Closed`. Each state is a distinct type, so
  subscribing before connect, publishing after shutdown, or a double shutdown do not compile for
  the owner of the handle. The broker itself carries no subscriber or publisher type, so one
  application can mix broker kinds.
- Construction stays synchronous and I/O-free: `new(addrs)` only records config, all network work
  happens in `connect`, and the connected form holds the live client directly - it never checks a
  "maybe connected" state. A shared cell that `connect` fills is a legal internal pattern for
  handles given out before connect, but it is not the contract.
- A task the broker starts on its own behalf (a delayed-redelivery timer, a reply dispatcher, a
  commit window) runs on the runtime `connect` ran on: keep `Handle::current()` from `connect` in
  the connected form and spawn through it, never `tokio::spawn` from a publish, settle or request
  path. `harness::lifecycle` and the `requester`, `batches`, `transactions`,
  `owned_transactions` and `seeking` suites call from a runtime that stops.
- What stays a runtime rule is aliasing: publishers handed out earlier and clones of a shareable
  broker must surface an error when used after shutdown, never a silent success against a dead
  connection. `shutdown` never blocks or panics; do all fallible teardown there.
- The per-message traits (`Subscriber`, `Settle`, `Publisher` and the capability traits) are one
  trait per concept for every runtime. Their futures and supertraits ask for `Send` when `tokio`
  is on and for nothing on the embedded runner alone; the lifecycle traits (`Broker`,
  `ConnectedBroker`, `Subscribe`, `SubscriptionSource`, `PublishPolicy`) carry no `Send`. A broker
  whose client holds `Rc` or `RefCell` implements all of them as they are and serves the embedded
  runner; a build with both runtime features takes the stricter bound, so it does not compile
  next to tokio. A delivery implements `IncomingMessage` (the accessors) and `Settle`.
- A broker on a channel or a socket (a device broker) returns a probe from `Subscriber::ready_hint`:
  a `ReadyHint` handle on the state its stream reads, taken before the stream opens (an owned
  handle: the signature ends in `+ use<..>` listing the subscriber's type and const parameters, no
  lifetime). `may_be_ready`
  is `true` whenever the next poll could return an item, an error or the end, and the stream
  registers its waker whenever it returns `Pending`. The embedded app skips the poll of an idle
  subscription while the probe says `false`; the constant `true` is legal and gains nothing. Run
  `harness::local_readiness` beside `run_local_suite` to hold the probe to this.
- Implement `Subscribe` on the **connected** form for the by-name `#[subscriber("topic")]` form,
  and ship a `SubscriptionSource<Connected<B>>` descriptor for broker-specific options (even a
  parameter-less broker ships one). Give the descriptor a constructor and derive `Clone`; add
  `FromName` when a name alone is enough to build it.
- Every descriptor declares `type Copies`: one of three paths, the first two of which `Bare<..>`
  and `Counted<..>` refine. `AddressedCopies`: this process publishes
  the copies a retry is made of and the descriptor knows where they go (a subject, a topic, a
  stream, a queue); implement `RedeliveryAddressed` beside `SubscriptionSource`, which is what
  makes the address a property of the type. `NamedCopies`: this process publishes them but the
  descriptor addresses none (a wildcard subject, an MQTT filter, a Pulsar pattern, a list of
  topics), and the mount site names one with `.out_retry(policy).to(name)` or with a naming
  transform. `BrokerMoves`:
  the server or the client library moves the delivery itself (a delivery limit with a dead-letter
  exchange, a Pub/Sub dead-letter policy, an SQS redrive policy), so `.out_retry(..)` is a compile
  error at every mount site of that descriptor. The first two pair a retry publisher from
  `DefaultPublish`, so either over a broker without it does not compile.
- `Bare<AddressedCopies>` or `Bare<NamedCopies>`: the deliveries of the subscription arrive without
  headers, because it reads the payload alone. A count written on a copy is never read back there,
  whatever publisher the mount site names. Everything but the count works as with the path inside.
- `const READS_HEADERS: bool = false` on a `Subscriber` whose format has no headers, by a constant
  of that format, where the descriptor's `Copies` does not already say so with `Bare<..>`. Its
  cap above one then needs the broker's count, and the startup refuses it otherwise. A wrapper over
  a subscriber passes the wrapped one's answer on. `harness::lifecycle` holds the subscription to
  it; call it once per format, with the source of that format. Where the subscription reads
  headers, give the check a publisher that writes them: it fails over one that does not.
- `Counted<..>`, over `AddressedCopies`, `NamedCopies` or either under `Bare`: your broker counts
  the deliveries of the subscription and reports the number in `redelivery_count()`. Declare it
  only where the number grows through `nack(true)` and through a `nack_after` of the broker's own
  (`supports_nack_after`), because a copy the runtime publishes is counted from one.
  `BrokerMoves` takes neither refinement, and `Counted<..>` goes outside `Bare<..>`.
- A `Counted` descriptor under a cap or a dead letter implements `CountsDeliveries<Connected>`
  beside `SubscriptionSource`. `uncounted` is required: `None` where this value counts, and
  otherwise what the startup error prints in place of the general advice: the mode, why it keeps no
  count, and the way out (under `Bare<..>` an envelope with headers, which producers write too, or a
  counted mode; over a publisher without headers, `.out_retry(policy)`). Whole sentences,
  capitalized, no final period. A descriptor that wraps another asks the one inside. The bare `Name` counts by itself where
  `Subscribe::Copies` is `Counted`.
  The runtime does not override a delay your broker offers, so in a mode `uncounted` names either
  `supports_nack_after` answers `false` and the runtime publishes the delayed copy, or the delivery
  that comes back after `nack_after` carries `RETRY_COUNT_HEADER` advanced by one. Otherwise a cap
  is never reached and the message circles.
- A copy path chosen by a type parameter is bounded by `AddressesCopies` where the descriptor
  implements `RedeliveryAddressed`, and by `CountedPath` where it implements `CountsDeliveries`.
- `Subscribe` carries the same `type Copies` for the by-name form: `AddressedCopies` where a
  publish under a subscribe name reaches the subscription opened by it, and the name is then the
  address; `NamedCopies` where it is not (a Pub/Sub subscription, an MQTT filter).
  `harness::redelivery_address` holds an addressed descriptor, and the bare `Name` where
  `Subscribe::Copies` is `AddressedCopies`, to its answer; `retry::broker_moves` holds a
  `BrokerMoves` descriptor to the cap and dead-letter destination it declares; and
  `harness::lifecycle` covers the rest of the ladder, headers included.
- `declare_retry` hands the descriptor the registration's `max_retries(..)` and `dead_letter(..)`
  before it subscribes. Apply them to your own topology where the broker has a mechanism for them,
  and only when both are declared; keep the default otherwise and the runtime applies them.
- A lone `dead_letter(..)` reads as zero retries. A crate that refuses every cap lets zero with a
  dead letter through where its server can send a failed delivery away by itself. A server that
  counts deliveries takes `max_retries.saturating_add(1)`, one that counts redeliveries takes the
  number as it is, and a limit below the server's minimum is refused at startup.
- Override `IncomingMessage::redelivery_count` where the transport counts its own deliveries
  (JetStream `num_delivered`, SQS `ApproximateReceiveCount`, Pub/Sub `delivery_attempt`), so a
  registration's cap counts the broker's redeliveries and not only the copies the runtime
  published. The first delivery answers 1. A cap reads this count wherever a delivery reports it.
  Declare the subscription `Counted` too: without that the compiler and the startup do not take the
  count into account, and ask for a header. A count reported without `Counted` also hides the
  header, so a published copy counts from one and never reaches the cap.
- The broker's count and `RETRY_COUNT_HEADER` are never added or mixed. Increment the header on a
  copy your crate republishes (a wait queue, a retry topic) only where the cap reads it: where the
  transport counts nothing, or in a mode `uncounted` names. A transport that counts, but whose wait
  queue brings the message back as a new entry, starts the count over, so that mode may not say it
  counts. Either hold the original delivery through the delay, so that the server's count keeps
  growing, and declare the mode counted; or name the mode in `uncounted` and bring the message back
  with the header advanced. `retry::counted` holds a crate to either.
- What a publisher writes is its `Payload`: `Bare<Take>` or `Bare<Lend>` where the envelope has no
  headers. Its `send` refuses a message that has headers, which `harness::lifecycle` checks. A
  service's publish layers that write headers are left out of its publishes.
  A publisher that finds the envelope by name declares `Take` or `Lend` and overrides
  `carries_headers(destination)`, with an answer it already holds: the runtime asks when a
  subscription opens, for each retry copy and dead letter, and may ask per publish under a header
  publish layer, which is left out where the answer is no. A policy fixed to one envelope
  declares `Bare<..>`. Where the answer is no, the copy is the payload alone, and a warning says which
  headers stayed behind: the delivery's, where it had any beyond the retry count, and those a
  publish layer wrote.
- What refuses a cap that nothing counts, on any subscription but `Counted` and `BrokerMoves`:
  the compiler refuses `max_retries(..)`, at any number, where the subscription is `Bare<..>` or
  the publisher of the copies (`.out_retry(policy)`, else the `DefaultPublish` policy) is
  `Bare<..>`; the startup refuses a cap above zero where `carries_headers` answers no for the
  destination of the copies, or the opened subscriber's `READS_HEADERS` is `false`. No retry
  (`max_retries(0)`, a lone `dead_letter(..)`) asks for no count. A `Counted` descriptor with
  `CountsDeliveries` compiles whatever its mode. Its value is judged at startup: `uncounted` answers `Some`, and the copies have no
  header the subscription reads.
- The compiler also refuses `RedeliveryAddressed` over `NamedCopies` or `BrokerMoves`,
  `CountsDeliveries` over a path that is not `Counted`, a cap on a `Counted` descriptor without
  `CountsDeliveries`, and `.out_retry(..)` over `BrokerMoves`.
- Override `IncomingMessage::decode_error` where your broker reads a delivery into a value itself
  and can fail where no codec runs (a column whose type differs from the field's): return the
  error, and the runtime settles the delivery by the subscription's decode policy before any
  handler sees it, on every input lane and for each delivery of a batch. A batch that lends its
  values as one slice has no value for such a delivery: put it past the end of the slice.
- Publishers split into policy plus live form: ship a freely constructible policy type carrying the
  options, implement `PublishPolicy<Connected>` to pair it into the live publisher, and implement
  `DefaultPublish` on the connected form when the plain policy works as-is (so `b.include(def)`
  compiles with no `.out_reply(..)`). Make mode selection a policy type transition, not a runtime
  flag: only the transactional policy's live form implements `TransactionalPublisher`.
- A live publisher is `Clone` (a handle on the same connection; shared state behind an `Arc`), so
  a handler moves its `Out` entry into an `.error` continuation. A publisher that holds a client
  directly clones the handle or wraps it in an `Arc`.
- Implement `Publisher::send` and `Transaction::send`. Their last argument is a `FromFramework`,
  which only the framework makes: ignore it, and in a layer over another publisher pass on the one
  you were given. A service publishes with `.message(&value).publish()` and never calls these.
- `Publisher::send` returns `PublishOutcome<'msg, Self::Error, Self::Payload>`: a refused
  publish hands the unsent message back, with `PublishMessageError::with_message(error, msg)`, or
  converts the bare error with `.into()` or `?` where the client consumed the buffer. The returned
  message names the destination, payload and headers that were published; a `Take` client that
  consumed the buffer returns none. A handler's `Out` republishes it as it was.
  `lifecycle::refused_publish_returns_message` takes `Unsent::Returned` or `Unsent::Consumed` and
  holds the broker to its declaration. The publishes the runtime makes for a delivery (reply,
  `retry_after` copy, dead-letter copy) report a failure to the handler's `.error` continuation, and a failed
  reply is acknowledged.
- Per-message settings (a QoS, a priority, an ordering key, an expiration) are `Publisher::Options`,
  a type you own with every field optional (`()` when you have none). The policy holds the defaults,
  `send(msg, options, by)` resolves the call's fields over them, and `options` is `None` on every
  path with no call site - a reply, a deferred retry. `Transaction` names an `Options` of its own,
  because a transaction may honour a different set than the publisher it was opened from. A value
  you cannot honour is a publish error, never a silent fallback;
  `conformance::message_shape::publish_options` checks all three.
- `DescribeServer` reports a coordinate, not the configuration: the host and port clients connect
  to, never credentials - the generated document is published. A broker configured from a URL
  builds its `ServerSpec` with `ServerSpec::from_url` (several addresses: `host_from_url` each);
  trimming the scheme off the URL and passing the rest to `ServerSpec::new` keeps the userinfo, and
  that bug shipped in more than one broker crate.
- Protocol bindings ride the descriptor: `channel_bindings`, `operation_bindings` and
  `message_bindings` on `SubscriptionSource`, and `ServerSpec::bindings` for the server.
  Build each with `Binding::new(protocol, version, &body)`, which writes `bindingVersion` and
  checks the protocol against the specification's closed list, or with `Binding::extension("x-..")`
  where the specification has no binding for the transport. They are computed from the descriptor
  alone (the document is built before connect, so a live partition count or a queue ARN cannot
  appear) and never carry a credential; `conformance::harness::describes_without_credentials`
  checks that, and `conformance::message_shape` extends it to publish-policy bindings and to a
  server built from several addresses. All of it is gated on the core's `asyncapi` feature, which
  your crate forwards.
- Implement capability traits (`BatchSubscriber`, `TransactionalPublisher`, `OwnedTransactions`,
  `Requester`, `Partitioned`, `Seekable`/`Seeker`, `Positioned`, `DescribeServer`) only for what
  the broker natively supports - never emulate. `BatchSubscriber` is the exception worth stretching
  for: a transport that delivers one message at a time still offers it, assembled on the client
  with the core's `BufferedSubscriber`, whose `batches` honours the size the mount named. The
  batch is collected into a `BatchSlot` the runtime lends and reuses (a `Vec` of your messages is
  one; a batch type of your own implements the trait, and its `hand_over` trades the `Vec` of its
  deliveries with the runtime's buffer, so no delivery is copied), so `batches` returns a
  `BatchStream` whose `poll_fill` pushes into the slot and allocates no container. The size
  is the framework's word and not yours; the deadline that closes a partial batch is yours, so put
  it on your descriptor (`.max_wait(..)`) - the 10 ms default is sized for an in-process bus, and
  the shipping broker crates settle between 10 and 50 ms. Put the capability on
  `Subscribe::Subscriber` too, or a `&[T]` body on `#[subscriber("topic")]` fails to compile.
  A subscriber that implements `BatchSubscriber` sets `const DELIVERS_BATCHES: bool = true;` in its
  `Subscriber` impl, so `Buffered` over it does not build; `conformance::capabilities::batches`
  checks it.
  Declining it is still right where batching breaks a guarantee the transport carries (a ZeroMQ
  `ROUTER` answers each peer at its own address, and a batch's replies share one context); say so
  in your crate's docs.
- `Requester::send_request` resolves once the request is sent and gives back a `PendingResponse` of
  your own type: it owns what receives the response (an inbox subscription, a channel fed by your
  reply consumer), keeps a response that comes before `wait`, counts its time from the sending and
  reports it through `time_left`, ends in `NoResponse::TimedOut` or `NoResponse::Failed`, and
  gives the response up when it is dropped. Implement `Requester` without its type parameter:
  that is what a handler's bound says about the codec of its responses. The timeout is a setting
  of the policy with the call's over it. Put the address of the response in the `reply-to` header
  and, where you match responses by it, the identity in `correlation-id`: the core's `ToRequester` reads both. Run
  `capabilities::requester`, and `requests::in_process` / `requests::live`, which drive two
  handlers of one app through `TestApp`.
- A delivery that already holds a decoded value (a row a database driver read) implements
  `Carries<T>`, answering `None` where the value is gone so the runtime settles it by the decode
  policy; a batch that keeps its values in one buffer implements `CarriesBatch<T>`, value `i`
  belonging to delivery `i` and value-less deliveries last. Where the service publishes the
  copies (`AddressedCopies`, `NamedCopies`), such a delivery answers `payload()` with the
  message's bytes: the runtime's retry and dead-letter copies carry them and the headers, and your
  broker reads the same value back from a copy; on `BrokerMoves` the broker moves the delivery
  itself and the runtime publishes no copy. Your derive writes the type's `Input`
  impl with the `SoloCarried` axis; the type needs `Clone` and no `Deserialize`. On this lane a
  batch context of yours is built from the batch (`BuildBatchContext<YourBatch>`) and, for retry
  copies, from each delivery. Run `capabilities::carries` and `capabilities::carries_batch`.
- Expose the per-delivery context as a `#[non_exhaustive]` typed struct plus `ContextField` key
  types (unit structs with an associated `Context` and owned `Value`), so handlers can take
  `Ctx<Partition>`-style parameters. No type-map, no heap on the delivery path. A position that is
  not `Copy` borrows on the read side (`Field::Value<'a>` is generic over the source's lifetime);
  only the `ContextField::Value` behind `Ctx<K>` has to be owned and `'static`, so that key clones.
- Your prelude has three layers in this order: `pub use ruststream::prelude::*;`, the crate surface
  a service names (the broker, its subscription source, its `Config`, its error, the `ContextField`
  keys a body reads), and your publish policies aliased to the uniform mount-site names
  (`NatsPublish as Publish`, `KafkaTransactionalPublish as TransactionalPublish`,
  `LapinRequest as Request`), with the consumer-side capability traits you implement added next to
  them as a manifest. A handler body imports only the core prelude and bounds a slot with the
  broker capability trait (`Out<impl Publisher>`, `Out<impl TransactionalPublisher>`,
  `Out<impl OwnedTransactions>`, `Out<impl Requester>`); a routes file imports yours. The one
  exception is a body adjusting a per-message setting: it imports your prelude for the step and
  names your options type in the bound, and its signature then says which broker it is tied to.
  The core exports no trait under the policy names, so the aliases collide with nothing - but your
  prelude must never shadow a core name with anything of yours, because an explicit re-export beats
  the core glob silently and the error lands in the service's file. Leave out a trait whose method
  collides with a defaulted core one (`Partitioned::partition_key` against
  `IncomingMessage::partition_key`), and leave `BatchSubscriber` out of the manifest entirely: the
  framework calls it and no body ever writes it as a bound. Pin both halves behind your own glob:
  `fn _p<T: Publisher>() {}` and `let _: Publish = Publish::default();`.
- A mount-step extension trait (a setting in the broker's own vocabulary) bounds on
  `IntoDeclared<Mk>` when it is written right after a handler, and on `SubscriberBuilder<Def,
  MySource, ..>` when it follows the source. A handler or router used outside any mount names its
  state, `h::<()>`.
- `ack` consumes `self`; for transports without acks return `AckError::Unsupported`, at every
  settling site. That answer is what lets the runtime tell a transport that honoured a delay from
  one that cannot hold a message back, and the conformance suite passes on it. A handle that
  carries a constant for a run of messages (a tenant, a producer name, a schema id) returns it from
  `base_headers` rather than writing it inside `publish`; the builder writes the call site's
  headers over that base key by key. The base goes on a message only where
  `carries_headers(destination)` answers yes, and a `Transaction` of a publisher that picks by name
  answers it, and returns `base_headers`, as that publisher does. A delivery setting is not one of
  those - it belongs to the message, as a field of `Options`. Errors and logs are self-explanatory:
  name the subscription and the type involved, not just the raw error.
- Ship a `cargo generate` template per transport or topology (`templates/nats`, `templates/nats-js`)
  and render plus `cargo check` it in your own CI, so an API change breaks your build rather than a
  user's first one. Template blocks are additive only, and the package manifest is
  `Cargo.toml.liquid`: cargo parses every `Cargo.toml` in a git source and a placeholder in the
  package name breaks every dependent.
- Integrations that need async I/O around encode/decode (schema registries, wire-format envelopes)
  are middleware on the async edges: transcode on the subscription's delivery path for consuming,
  and a core publish layer (`RustStream::publish_layer`, `Router::publish_layer`) for publishing: a
  `BarePublishLayer` where it writes no header, so it runs over publishers with headers and without,
  and a `PublishLayer` where it writes one. Never a custom sync `Codec` and never hooks threaded
  through the publisher - handlers stay on the default codec. A framing layer also runs on retry
  copies and dead letters, which carry the delivery's payload, and it is right there because the
  delivery path undoes the frame before the handler: the delivery's `payload()` is the plain bytes,
  so a copy is framed once. Tell the user where the layer goes: on
  the app it does not reach the `Out` slots of a mounted router, and on both the app and a router it
  wraps that router's replies twice. To run a publish layer once on every publish:
  - where no router has an `Out` slot, add it to the app alone;
  - otherwise add it to every router, mount each with its own `include_router` and every handler
    through a router, and leave it off the app.

  A router merged into one that has the layer runs it twice on its replies and copies.
- Raw librdkafka-style client options go through a passthrough builder (`config(key, value)`), not
  one wrapper method per option. Auth (TLS, SASL) rides that passthrough; surface only the cargo
  features that build hermetically everywhere, and let users enable exotic client features by
  depending on the client crate directly (cargo features are additive).
- Testing: the in-process mode is part of the broker contract. Under a `testing` feature implement
  `InProcess` on the production broker (`connect_in_process(self)`: the consuming transition to the
  broker's own connected form over an in-process transport, no I/O), `TestableBroker` on that
  connected form, and register the production type with `register_testable_broker!(YourBroker)`,
  so `TestApp::start` runs a service's production app in process and a test addresses the broker
  as `tb.broker::<YourBroker>()`. The connected form, subscriber, publishers and delivery type each
  gain an in-process variant that exists only under the feature (without it: one variant, no
  branch); the transport has no configuration of its own and reads every setting from the
  production broker. It never succeeds where the real broker fails: a publish, ack, requeue or
  subscription the server rejects or strands is rejected in process the same way, and it keeps
  what the server keeps: a queue or a log returns `Backlog::Delivered` from
  `TestableBroker::backlog` and delivers what was published before a subscription opened
  (publish/subscribe keeps the default `Backlog::Missed`). Run the contract
  suites in process as well as against a real server (`run_suite` connects in process; wrap the
  broker in `harness::InProcessBroker` for `lifecycle` and the capability suites), and run
  `lifecycle` because it asks whether a publisher made before the shutdown errors afterwards. Acks
  are answered the way the real transport answers them, including `AckError::Unsupported`.
  Reproduce what the client does (competing consumers, group distribution, correlation, buffering
  until commit); broker-side semantics (fencing, cluster atomicity, broker-held timeouts) are
  tested live with `TestApp::start_live`, and every gap gets a comment naming the assertion it
  makes unsound plus a test pinning it.
- The zero-cost floor holds for a broker crate as it does for the core: a delivery and a publish
  allocate nothing the client does not, make no `dyn` call and take no extra atomic or copy of a
  payload, at every payload size. A change on those paths reports instructions and allocations per
  message against the raw client from the crate's benchmarks, built with fat LTO and without the
  `testing` feature, which is never benchmarked.
