//! Procedural macros for [RustStream](https://github.com/powersemmi/ruststream).
//!
//! Re-exported from the `ruststream` crate under the `macros` feature; depend on that rather than
//! on this crate directly.

#![forbid(unsafe_code)]

mod app;
mod expand;
mod from_ref;
mod in_messages;
mod lanes;
mod message_info;
mod outgoing;
mod parse;
mod runtime;
mod slots;

use proc_macro::TokenStream;
use syn::{DeriveInput, ItemFn, parse_macro_input};

use app::{AppRuntimeArgs, expand_app};
use parse::SubscriberArgs;

/// Turns an `async fn` handler into a mountable subscriber definition.
///
/// The attribute carries the declarative settings of the subscription; the *shape* of the
/// handler - one message (`&T`) or a whole batch of them (`&[T]`) - is read off the signature,
/// which is the only place it was ever really written. Which lane a type rides is the type's
/// own business: a `serde` type decodes through the scope codec, a `#[derive(Deserialized)]`
/// type constructs itself from the payload bytes, a `#[derive(InMessages)]` enum decodes as the
/// variant its rule picks (each variant through its own model's lane), and a reply encodes
/// through the reply codec unless its type is `#[derive(Serialized)]`, in which case its bytes
/// leave as they are.
///
/// ```ignore
/// /// Processes incoming orders.
/// #[subscriber("orders")]
/// async fn handle(order: &Order) -> HandlerOutcome { HandlerOutcome::ack() }
/// // later: broker_scope.include(handle);
///
/// // reply form: the return value is encoded and published through the reply publisher
/// // attached at the include site (the broker's default without it), at the destination its
/// // own type declares.
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "responses")]
/// struct Response { /* ... */ }
///
/// #[subscriber("requests", reply)]
/// async fn reply(req: &Request) -> Response { /* ... */ }
///
/// // a reply type declaring no name takes the clause's:
/// #[subscriber("requests", reply("responses"))]
/// async fn reply_elsewhere(req: &Request) -> Receipt { /* ... */ }
///
/// // reply form with explicit ack control: `Ok` publishes the reply, `Err` skips it and the
/// // dispatcher settles by the returned HandlerOutcome.
/// #[subscriber("requests", reply("responses"))]
/// async fn confirm(req: &Request) -> Result<Response, HandlerOutcome> { /* ... */ }
///
/// // batch form: the slice parameter says the handler takes the whole decoded batch; the
/// // subscription's subscriber must implement BatchSubscriber (natively, or through the
/// // buffer the mount site adds).
/// #[subscriber("orders")]
/// async fn bill(orders: &[Order]) -> HandlerOutcome { /* settles the whole batch */ }
///
/// // raw form: no codec, no serde - the input type deserializes itself from the payload
/// // bytes. `Deserialize` means the framework's codec does it; `Deserialized` means it is
/// // already done by the user's own type.
/// #[derive(Deserialized)]
/// struct Frame<'a>(&'a [u8]);
///
/// #[subscriber("frames")]
/// async fn on_frame(frame: &Frame<'_>) -> HandlerOutcome { /* parse it yourself */ }
///
/// // raw batch: the batch shape on the same lane; the views borrow the batch's own messages
/// // for the duration of the call.
/// #[subscriber("frames")]
/// async fn ingest(frames: &[Frame<'_>]) -> HandlerOutcome { /* parse them yourself */ }
///
/// // the settings the attribute leaves out are filled in at the mount site, through the same
/// // builder the attribute expands into:
/// #[subscriber]
/// async fn audit(order: &Order) -> HandlerOutcome { HandlerOutcome::ack() }
/// // later: broker_scope.include(audit.name(subject).workers(nonzero!(4)));
///
/// // raw reply: the reply type carries its own bytes, so they are published as they are -
/// // no codec on the way out. `Serialize` means the framework's codec does it; `Serialized`
/// // means it is already done by the user's own type. The same reply clause serves both
/// // wires, and Result<Export, HandlerOutcome> gives the usual explicit ack control.
/// #[derive(Outgoing, Serialized)]
/// struct Export(Vec<u8>);
///
/// #[subscriber("frames", reply("frames-out"))]
/// async fn mirror(frame: &Frame<'_>) -> Export { Export(frame.0.to_vec()) }
///
/// // the lanes mix freely (the gateway shape): the input decodes with the scope codec, the
/// // returned bytes still go out unencoded - and the other diagonal (a Deserialized input
/// // with an encoded serde reply) works the same way.
/// #[subscriber("orders", reply("orders-wire"))]
/// async fn encode(order: &Order) -> Export { /* your wire format */ }
/// ```
///
/// A reply type derives `Outgoing`: `#[outgoing(name = "..")]` on it is the destination, and a
/// derive without a name takes the clause's `reply("..")` as the destination instead. A declared
/// name wins over the clause's, and startup logs a warning when the two differ.
///
/// Without a `reply` clause the handler returns any accepted outcome shape (a `HandlerOutcome`,
/// `()`, or `Result<_, E>`). In a `Result`, `Ok(())` acks and `Ok(outcome)` settles by that
/// outcome. A `HandlerOutcome` in `Err` settles the message by it, continuations included, so
/// `map_err` before `?` chooses the settlement. An error of any other type drops the message, and
/// its value is discarded. In a generic handler, an error type that names a parameter and a
/// lifetime other than `'static` (`P::Error<'_>`) drops too, even where it is a `HandlerOutcome`.
/// Attach a post-settle continuation with
/// `HandlerOutcome::ack().and_after` (any outcome works), which runs after the message is
/// settled. With one it returns the reply value to publish, or
/// `Result<Reply, HandlerOutcome>` to control acknowledgement: `Err(outcome)` publishes nothing
/// and settles by `outcome`. The `Result` form is
/// detected syntactically, so spell it out in the signature (a type alias is treated as a plain
/// reply type). A failed reply publish is logged and the delivery is acknowledged on both wires:
/// the handler already did its work, and `ctx.after(..).error(..)` learns of the loss.
///
/// A `&[T]` message parameter makes the definition a batch one: the handler runs once per batch
/// pulled from the subscription's `BatchSubscriber` (added by the mount site's buffer for
/// subscriptions without native batching). It returns one outcome
/// for the whole batch (`HandlerOutcome`, `()`, `Result<_, E>`), or a per-element
/// `Vec<HandlerOutcome>` to settle element `i` of the slice with outcome `i`, each element
/// carrying its own optional `and_after` continuation. In a `Result`, `Err(outcome)` settles every
/// message by that outcome, `Err` of the per-element collection settles element by element, and an
/// error of any other type drops the batch. A `&[Message<H, T>]`
/// parameter pairs each element with its typed header contract: the core decodes both under the subscriber's decode policy, and the body
/// reads `element.headers` next to `element.body` (the single-message counterpart stays the
/// `Headers<T>` extractor parameter). A batch body may name the broker's subscription-scoped
/// batch context (`ctx: &mut Context<'_, MemoryBatchContext>`-style) to reach handles every
/// delivery of the subscription shares, like a seeker.
///
/// Combining a batch handler with `reply(..)` produces a batch reply definition: the handler
/// returns `Vec<Reply>` (or
/// `Result<Vec<Reply>, HandlerOutcome>` for explicit ack control, all-or-nothing - selective
/// outcomes do not compose with a transaction), every reply is published to the reply name, and
/// the whole batch is acked after. Name the reply's policy with `.out(Reply, ..)` at the mount
/// site for independent reply publishes, and chain `.transactional()` for one transaction per
/// batch.
///
/// A `workers(n)` clause processes up to `n` deliveries (or batches) of this subscriber
/// concurrently on long-lived workers; global processing order is lost by design, and
/// back-pressure holds at `n` in-flight deliveries. `workers(n, by_key)` switches to `n`
/// sequential workers keyed by the message's partition key, preserving per-key ordering
/// (single-message forms only). The default is the sequential loop.
///
/// A `threads(n)` clause is the same position for a handler that computes: the subscription's
/// deliveries (or batches) are handled on `n` dedicated threads of its own, each running a
/// current-thread runtime, so the computation holds up none of the app runtime's threads.
/// `threads(n, by_key)` keeps a key on one thread. A subscription names `workers(..)` or
/// `threads(..)`, not both. What the delivery leaves behind (continuations, hooks, a retry timer)
/// stays on its thread; the handler sends work to the app's runtime through the `spawn` and `run`
/// methods of a `Ctx(main): Ctx<MainRuntime>` parameter.
///
/// ```ignore
/// #[subscriber("images.resize", threads(8))]
/// async fn resize(job: &Resize) -> HandlerOutcome {
///     render(job);
///     HandlerOutcome::ack()
/// }
/// ```
///
/// Clause values need not be literals: `workers(..)` and `threads(..)` take any `usize` expression (a constant,
/// a static, a function call - an integer literal keeps the compile-time zero rejection, a
/// runtime value of zero panics at registration), `reply(..)` takes a `&'static str`
/// expression, and `on_failure(..)` keys accept a `FailurePolicy` expression next to the keyword
/// vocabulary.
///
/// An `Out(out): Out<P>` parameter injects a live publisher, paired at startup from the
/// policy attached at the include site (`b.include(f).out(marker, policy)`); its optional third
/// position declares the message set the handler publishes (`Out<impl Publisher, Marker,
/// (A, B)>` - a tuple, a single type, or a `#[derive(OutMessages)]` set enum), narrowing what
/// the publish builder accepts on it, and the generated document reports that narrowed list as
/// the handler's send operations. `Out` parameters combine freely in one handler: with each
/// other, with a byte input, with a batch handler, and with every reply form (the two `reply`
/// spellings and the batch publishing form). An `Out` parameter's attachment is
/// required at the include site: one `.out(marker, policy)` per slot, next to the reply's own
/// optional `.out(Reply, policy)`, and a `.build()` to commit. Repositioning a
/// subscription from inside the body is not a parameter but a broker context field: the broker
/// publishes its position and seek-handle keys, and the handler reads them with the `Ctx`
/// extractor like any other broker field.
///
/// A `start_at(<position>)` clause opens the subscription at that position instead of the
/// broker's default, seeking before the first delivery ("start from the latest on deploy",
/// "replay the whole log"). The position is the broker's own type, named by its constructor
/// (`MemoryPosition::start()`, a Kafka-style `latest()`); the source's subscriber must
/// implement the `Seekable` capability, so the clause does not compile against a broker
/// without a replayable log. The position is forced on every startup; without the clause the
/// subscription simply opens at the broker's default, and conditional defaults stay on the
/// broker's own subscription descriptor.
///
/// ```ignore
/// // Opens at the start of the log: entries published before the service started are
/// // replayed into the fresh subscription.
/// #[subscriber("audit", start_at(MemoryPosition::start()))]
/// async fn record(entry: &Entry) -> HandlerOutcome { /* ... */ }
/// ```
///
/// In both forms the handler may declare an optional second parameter, the per-delivery
/// `&mut Context`, to read app state or publish manually. Any further parameter is an extractor: its
/// type must implement
/// [`FromContext`](../ruststream/runtime/trait.FromContext.html), and the generated handler resolves
/// it from the delivery context (in declaration order) before the body runs, so dependencies arrive
/// as arguments. A failed extraction settles the delivery by the rejection's `HandlerOutcome`
/// without running the body.
///
/// ```ignore
/// // `State<Db>` is resolved from the application state before the body runs.
/// #[subscriber("orders")]
/// async fn handle(order: &Order, State(db): State<Db>) -> HandlerOutcome { /* ... */ }
/// ```
///
/// The handler may have type and const parameters of its own, with bounds and a `where` clause,
/// so one handler serves several sets of static adapters, each monomorphized. A parameter may
/// stand in `State`, `Ctx`, an extractor of your own, the context's state, the bounds of an
/// `Out`, the return type of a handler without `reply`, and in `workers(N)` and `reply(P::DEST)`.
/// It may not stand in the message input, the typed headers, the reply type or the message set of
/// an `Out`: the `AsyncAPI` document reads these schemas where the handler is declared. It may not
/// stand in the slot marker of an `Out` either: the marker is a unit type the handler and the
/// mount site both name as a value. The mount site names the handler's parameters first and leaves
/// the rest to inference: one `_` for each `Out` slot, then one for the state unless the
/// `&mut Context` parameter names it.
///
/// ```ignore
/// #[subscriber("requests")]
/// async fn split<P: Ports>(key: &Key, State(service): State<Split<P>>) -> HandlerOutcome {
///     match service.storage.put(&key.key).await {
///         Ok(_) => HandlerOutcome::ack(),
///         Err(_) => HandlerOutcome::drop(),
///     }
/// }
///
/// fn app<P: Ports>(state: AppState<P>) -> impl App {
///     RustStream::new(AppInfo::new("media-router", "0.1.0"))
///         .on_startup(async move |()| Ok::<_, Infallible>(state))
///         .with_broker(MemoryBroker::new(), |b| b.include(split::<P, _>.workers(nonzero!(2))))
/// }
/// ```
///
/// The attribute expands into the definition and then the settings builder over it, so the
/// clauses above are exactly the calls a user would write at the mount site (see
/// `SubscriberSettings` in the core crate). A setting the attribute names is fixed in the
/// definition's type and its builder method no longer applies, so the two can never disagree.
///
/// # On the embassy runtime
///
/// With the facade's `embassy` feature and the Tokio runner off, the attribute emits the same
/// body, and `Out<impl Publisher>` asks for the `Publisher` of the board's broker. Nothing is
/// asked to be `Send` there: the body's future is polled on the app's one task, so it may hold
/// values that are not `Send` across an `.await`. A handler with an `Out` parameter, one message or a
/// batch, does not reply.
///
/// ```ignore
/// use std::rc::Rc;
///
/// use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
/// use ruststream::prelude::*;
/// use ruststream::runtime::{EmbeddedApp, Mounts};
///
/// #[derive(Deserialized)]
/// struct Level<'a>(&'a [u8]);
///
/// #[derive(Outgoing, Serialized)]
/// #[outgoing(name = "alerts")]
/// struct Alert(Vec<u8>);
///
/// #[derive(OutSlot)]
/// #[publishes(Alert)]
/// struct Alerts;
///
/// #[subscriber(LocalMemorySource::new("levels"))]
/// async fn on_level(level: &Level<'_>, Out(alerts): Out<impl Publisher, Alerts>) -> HandlerOutcome {
///     // Held across the publish: the future is not `Send`, and on this runtime it need not be.
///     let seen = Rc::new(level.0.to_vec());
///     match alerts.message(&Alert(seen.to_vec())).publish().await {
///         Ok(()) => HandlerOutcome::ack(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[ruststream::app]
/// fn app(bus: LocalMemoryBroker<8>) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, |b| b.include(on_level).out(Alerts, LocalMemoryPublish))
/// }
/// ```
#[proc_macro_attribute]
pub fn subscriber(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as SubscriberArgs);
    let func = parse_macro_input!(item as ItemFn);
    expand::subscriber(&args, &func).unwrap_or_else(|err| err.to_compile_error().into())
}

/// Generates a `main` entry point for a `RustStream` service.
///
/// Place it on a synchronous, argument-free function that builds and returns an application -
/// `impl App` (the recommended form, hiding the composed type parameters) or a concrete
/// `RustStream<_>`. The expansion keeps the function and adds a `main` that hands it to
/// `ruststream::runtime::cli::run_main`, producing a binary that understands the `run`,
/// `asyncapi gen` and `help` commands with no hand-written runtime boilerplate.
///
/// ```ignore
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("svc", "0.1.0")).register_broker(MemoryBroker::new())
/// }
/// ```
///
/// The attribute takes the runtime arguments of `#[tokio::main]`: `flavor = "current_thread"`
/// runs the service on a current-thread runtime, `worker_threads = n` sizes the default
/// multi-threaded one (`flavor = "multi_thread"` names the default). A service whose CPU-bound
/// subscriptions run on dedicated threads (`threads(n)`) sizes the runtime for its I/O alone.
///
/// ```ignore
/// #[ruststream::app(flavor = "current_thread")]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("svc", "0.1.0")).register_broker(MemoryBroker::new())
/// }
/// ```
///
/// # On the embassy runtime
///
/// With the facade's `embassy` feature the builder takes what the board hands the app (its
/// brokers, a radio) and returns `EmbeddedApp<impl Mounts>`. The attribute keeps the function
/// and adds, beside it, a module of the same name: `task`, the one `#[embassy_executor::task]`
/// that runs the app, taking the builder's arguments, and `CONTROL`, the app's `static Control`.
/// The device's crate depends on `embassy-executor`. A run that ends on an error leaves the
/// health at `Failed` and reports the error to the build's diagnostics (`tracing` with `alloc`, `log` or `defmt` without). The attribute takes no arguments on
/// this runtime, and the builder is not generic: the task is one concrete embassy task.
///
/// ```ignore
/// use embassy_executor::Spawner;
/// use ruststream::memory::local::LocalMemoryBroker;
/// use ruststream::runtime::{EmbeddedApp, Health, Mounts};
///
/// #[ruststream::app]
/// fn app(bus: LocalMemoryBroker<8>) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, |b| b.include(on_level).out(Alerts, LocalMemoryPublish))
/// }
///
/// #[embassy_executor::main]
/// async fn main(spawner: Spawner) {
///     spawner.spawn(app::task(LocalMemoryBroker::new()).unwrap());
///     // Later, from any task: read the health, or stop the app.
///     if app::CONTROL.health() == Health::Running {
///         app::CONTROL.stop();
///     }
/// }
/// ```
///
/// # On the compio runtime
///
/// `runtime = compio` runs the app on one single-threaded runtime per core, and
/// `cores = n` sizes it (omitted, every available core). The builder has the same shape as on
/// tokio, and the expansion hands it to `ruststream::runtime::compio::run_main`, so the binary
/// understands the same `run`, `asyncapi gen` and `help` commands. `cores` takes a number of at least
/// one; `flavor` and `worker_threads` belong to tokio and are refused here, as `cores` is on
/// tokio.
///
/// ```ignore
/// #[ruststream::app(runtime = compio, cores = 4)]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("svc", "0.1.0")).register_broker(MemoryBroker::new())
/// }
/// ```
#[proc_macro_attribute]
pub fn app(attr: TokenStream, item: TokenStream) -> TokenStream {
    let func = parse_macro_input!(item as ItemFn);
    let runtime = parse_macro_input!(attr as AppRuntimeArgs);
    expand_app(&runtime, &func).unwrap_or_else(|err| err.to_compile_error().into())
}

/// Derives [`MessageInfo`](../ruststream/trait.MessageInfo.html) metadata: the type name, its doc
/// comment, and its header contract.
///
/// The optional `#[message(headers(Meta))]` attribute declares the type's typed header
/// contract (see `MessageHeaders` in the core crate): `Meta` is serialized into the header map
/// on the typed publish path and lifted into the message's `AsyncAPI` headers schema. Without
/// the attribute the type declares no typed headers.
///
/// The derive describes a message the service receives, or replies with. A message the handler
/// sends through an `Out` slot declares where it goes as well, so it derives
/// [`Outgoing`](derive.Outgoing.html) instead - only that derive makes the type a declared
/// message set (see `OutMessages` in the core crate) the third `Out` argument can name.
///
/// ```
/// use ruststream::MessageInfo;
/// use serde::Serialize;
///
/// /// An order placed by a customer.
/// #[derive(MessageInfo)]
/// struct Order { id: u32 }
///
/// #[derive(Serialize)]
/// struct ChunkMeta { index: u32 }
///
/// #[derive(MessageInfo, Serialize)]
/// #[message(headers(ChunkMeta))]
/// struct ChunkDone { output_key: String }
///
/// assert_eq!(Order::NAME, "Order");
/// assert_eq!(Order::DESCRIPTION, Some("An order placed by a customer."));
/// ```
#[proc_macro_derive(MessageInfo, attributes(message))]
pub fn derive_message(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    message_info::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives everything a message type declares about being sent, from one `key = value`
/// attribute.
///
/// What it derives: the destination
/// ([`OutgoingDestination`](../ruststream/trait.OutgoingDestination.html)), an optional typed
/// header contract, and the [`MessageInfo`](../ruststream/trait.MessageInfo.html) metadata the
/// generated document reads (the type's name and doc comment).
///
/// The destination decides which positions the publish builder demands at the call site:
///
/// * `#[outgoing(name = "orders.done")]` fixes it - `publisher.message(&done).publish()` names
///   nothing.
/// * `#[outgoing(name = "orders.{tenant}.v1")]` declares a space of names - `to()` opens one
///   setter per placeholder, and the publish appears once the last one is bound.
/// * the derive alone declares nothing - the call site names it: `.to("orders.archived")`.
///
/// The same declaration decides a reply's destination: `#[subscriber(.., reply)]` publishes the
/// return value where its type says, and `reply("..")` supplies the destination of a reply type
/// that declares none. A reply type derives this in every case; a name template does not resolve
/// there, because the runtime has nothing to bind its placeholders with.
///
/// `headers = Meta` declares the typed header contract: `Meta` stays an ordinary serde struct
/// the derive does not touch, and the publish builder then demands `with_headers(&meta)`.
///
/// Do not combine with `#[derive(MessageInfo)]` on the same type: this derive already provides the
/// message metadata, and the two produce conflicting impls.
///
/// ```ignore
/// /// A finished order.
/// #[derive(Outgoing, Serialize)]
/// #[outgoing(name = "orders.done", headers = OrderMeta)]
/// struct OrderDone { id: u64 }
///
/// #[derive(Outgoing, Serialize)]
/// #[outgoing(name = "orders.{tenant}.{region}.v1")]
/// struct OrderPlaced { id: u64 }
/// // out.message(&placed).to().tenant("acme").region("eu").publish().await?;
///
/// #[derive(Outgoing, Serialize)]
/// struct OrderArchived { id: u64 }
/// // out.message(&archived).to("orders.archived").publish().await?;
/// ```
#[proc_macro_derive(Outgoing, attributes(outgoing))]
pub fn derive_outgoing(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    outgoing::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives [`FromRef`](../ruststream/runtime/trait.FromRef.html) for each field of an
/// application-state struct, so `#[subscriber]` handlers can inject any field with
/// `State<FieldType>` without a hand-written impl.
///
/// Each field gets a `FromRef` impl that clones it out of the state. Because the generated impl
/// carries no generic parameter, it is legal even for fields whose type comes from another crate (a
/// broker publisher, a client pool). A field that another field's type already claims, or that
/// should not be injectable, opts out with `#[from_ref(skip)]`; two fields may not share a type
/// (injection by type would be ambiguous).
///
/// ```ignore
/// #[derive(FromRef)]
/// struct AppState {
///     orders: OrderService, // handlers can now take `State<OrderService>`
///     #[from_ref(skip)]
///     config: Config,
/// }
/// ```
#[proc_macro_derive(FromRef, attributes(from_ref))]
pub fn derive_from_ref(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    from_ref::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives [`OutSlot`](../ruststream/runtime/trait.OutSlot.html) for a unit struct, making it a
/// slot marker for `Out<impl Publisher, Marker>` handler parameters. The marker's
/// [`NAME`](../ruststream/runtime/trait.OutSlot.html#associatedconstant.NAME) is the struct's
/// identifier, used by startup errors and test assertions.
///
/// The `#[publishes(Type, ..)]` attribute lists the message types the slot may publish, which is
/// also what the generated document reports for a handler leaving its `Out` parameter
/// unrestricted. The list is enforced, not only documented: publishing a type it does not name is a
/// compile error (see `ruststream::runtime::PublishedThrough`), so the document cannot fall behind
/// what handlers send. A marker without the attribute lists nothing, so the derive lets no message
/// through it. Each listed type declares its own destination with `#[derive(Outgoing)]`; listing
/// one type twice is an error.
///
/// ```
/// use ruststream::memory::MemoryPublish;
/// use ruststream::memory::prelude::*;
/// use ruststream::{Deserialized, OutSlot, Outgoing, Serialized};
/// use serde::Serialize;
///
/// #[derive(Deserialized)]
/// struct Chunk<'a>(&'a [u8]);
///
/// #[derive(Outgoing, Serialized)]
/// struct Frame(Vec<u8>);
///
/// #[derive(Outgoing, Serialize)]
/// #[outgoing(name = "chunks.done")]
/// struct ChunkDone { bytes: usize }
///
/// #[derive(Outgoing, Serialize)]
/// #[outgoing(name = "chunks.progress")]
/// struct Progress { percent: u8 }
///
/// #[derive(OutSlot)]
/// #[publishes(Frame)]
/// struct Encoded;
///
/// #[derive(OutSlot)]
/// #[publishes(ChunkDone, Progress)]
/// struct Events;
///
/// #[subscriber("chunks")]
/// async fn transcode(
///     chunk: &Chunk<'_>,
///     Out(encoded): Out<impl Publisher, Encoded>,
///     Out(events): Out<impl Publisher, Events>,
/// ) -> HandlerOutcome {
///     let frame = Frame(chunk.0.to_ascii_uppercase());
///     let done = ChunkDone { bytes: frame.0.len() };
///     if events.message(&Progress { percent: 50 }).publish().await.is_err()
///         || encoded.message(&frame).to("chunks.encoded").publish().await.is_err()
///         || events.message(&done).publish().await.is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("transcoder", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(transcode)
///             .out(Encoded, MemoryPublish)
///             .out(Events, MemoryPublish)
///     })
/// }
/// ```
#[proc_macro_derive(OutSlot, attributes(publishes))]
pub fn derive_out_slot(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    slots::expand_out_slot(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives a declared message set (`OutMessages` in the core crate) from an enum whose
/// variants each wrap one message model.
///
/// The enum is a type-level declaration: it is never constructed, its variants' inner types are
/// the set.
///
/// Naming the enum as the third `Out` argument (`Out<impl Publisher, Marker, SendSet>`)
/// declares that the handler publishes exactly those models: the publish builder compiles for
/// each of them (and for nothing else), and the generated `AsyncAPI` document lists them as the
/// handler's `send` operations. Each model declares where it goes with `#[derive(Outgoing)]`.
///
/// Do not combine with `#[derive(Outgoing)]` on the same enum: a type is a message or a set,
/// and the two derives produce conflicting impls.
///
/// ```ignore
/// #[derive(OutMessages)]
/// enum ConvertSends {
///     Progress(Progress),
///     Done(ChunkDone),
/// }
///
/// #[subscriber("chunks.raw")]
/// async fn convert(
///     chunk: &Chunk,
///     Out(out): Out<impl Publisher, Events, ConvertSends>,
/// ) -> HandlerOutcome { /* out.message(&Progress { .. }).publish() */ }
/// ```
#[proc_macro_derive(OutMessages)]
pub fn derive_out_messages(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    slots::expand_out_messages(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives a declared set of message models a handler receives (`InMessages` in the core crate)
/// from an enum whose variants each wrap one model, and the kind enum a discriminator names.
///
/// The enum is the handler's input (`&OrderEvent`), the receiving counterpart of
/// [`OutMessages`](derive.OutMessages.html). Each variant decodes through its model's own path:
/// the codec of the mount for a `serde::Deserialize` model, `Deserialized` for one that reads
/// its own bytes (a `prost` message). The generated document lists every model as a message of
/// the subscription, each with its own name, description, headers and content type.
///
/// The rule that picks the variant of one delivery:
///
/// * nothing: the variants are tried in their order, and the first that decodes wins; every
///   variant failing is a decode error carrying each variant's error.
/// * `#[in_messages(discriminate = path)]`: the named function reads the delivery (its headers
///   and raw payload) and returns `Option<OrderEventKind>`; the variant it names decodes once,
///   and `None` is a decode error naming the set.
/// * `#[in_messages(by_codec)]`: the decode codec reads a frame from the payload and names the
///   model. The set decodes the first model the codec's `FrameNames<Model>` impl says the frame
///   names, and a frame that names none is a decode error naming the set. The set implements
///   `InMessages<DecodeCodec>` only for the codecs that implement `FrameNames` for every model, so
///   mounting it under another one is a compile error at the mount site.
/// * `#[in_messages(header = "event")]` with `#[in_messages(value = "..")]` on every variant:
///   the header's value names the variant, the document carries the header with its `const`
///   value in each message's headers schema, and a missing header or an unknown value is a
///   decode error naming the header and the value seen.
///
/// Every variant wraps exactly one model, each model derives `MessageInfo`, a model appears
/// once, the enum takes no generic parameters, and the enum derives no `MessageInfo` of its
/// own: a set is not a message.
///
/// ```ignore
/// #[derive(InMessages)]
/// #[in_messages(header = "event")]
/// enum OrderEvent {
///     #[in_messages(value = "created")]
///     Created(OrderCreated),
///     #[in_messages(value = "cancelled")]
///     Cancelled(OrderCancelled),
/// }
///
/// #[subscriber("orders")]
/// async fn on_event(event: &OrderEvent) -> HandlerOutcome {
///     match event {
///         OrderEvent::Created(created) => { /* .. */ }
///         OrderEvent::Cancelled(cancelled) => { /* .. */ }
///     }
///     HandlerOutcome::ack()
/// }
///
/// // The rule as a function, for what an attribute cannot state (a schema id, a payload field).
/// #[derive(InMessages)]
/// #[in_messages(discriminate = by_event_header)]
/// enum OrderUpdate {
///     Created(OrderCreated),
///     Cancelled(OrderCancelled),
/// }
///
/// fn by_event_header(message: &impl IncomingMessage) -> Option<OrderUpdateKind> {
///     match message.headers().get("event")? {
///         b"created" => Some(OrderUpdateKind::Created),
///         b"cancelled" => Some(OrderUpdateKind::Cancelled),
///         _ => None,
///     }
/// }
///
/// // The rule asks the decode codec: a registry codec knows which record a schema id stands for.
/// #[derive(InMessages)]
/// #[in_messages(by_codec)]
/// enum OrderRecord {
///     Created(OrderCreated),
///     Placed(OrderPlaced),
/// }
///
/// // The codec the set mounts under names the records: `impl<Model: MessageInfo>
/// // FrameNames<Model> for Registry`, over a `Frame` that holds the record name.
/// ```
#[proc_macro_derive(InMessages, attributes(in_messages))]
pub fn derive_in_messages(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    in_messages::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives a self-deserializing input type (`Deserialized` in the core crate): `Deserialize`
/// means the framework's codec does it, `Deserialized` means it is already done by the user's
/// own type.
///
/// Covers the obvious shape - a newtype or single-field struct over the payload view
/// `&'a [u8]` - and emits the construction plus both `Input` spellings, so `&Frame<'_>` and
/// `&[Frame<'_>]` bodies mount.
///
/// A type that deserializes *itself* - a generated Protobuf message, a flatbuffers root, a capnp
/// reader - names its format's own reader with `#[wire(decode = <path>)]` instead, and then the
/// shape of the type is its own business. The path is a function `fn(&[u8]) -> Result<Self, E>`
/// (or `fn(&'a [u8]) -> Result<Self<'a>, E>` for a borrowing view); the derive calls it and
/// nothing here depends on the format's crate. `#[wire(prost)]` is the shorthand for
/// `prost::Message::decode`.
///
/// ```ignore
/// #[derive(Deserialized)]
/// struct Frame<'a>(&'a [u8]);
///
/// #[subscriber("frames")]
/// async fn inspect(frame: &Frame<'_>) -> HandlerOutcome { /* parse it yourself */ }
///
/// // What a generator's config puts on every message it emits.
/// #[derive(Clone, PartialEq, prost::Message, Deserialized)]
/// #[wire(prost)]
/// struct Order { #[prost(uint64, tag = "1")] id: u64 }
/// ```
#[proc_macro_derive(Deserialized, attributes(wire))]
pub fn derive_deserialized(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    lanes::derive_deserialized(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derives a self-serialized outgoing type (`Serialized` in the core crate): `Serialize` means
/// the framework's codec does it, `Serialized` means it is already done by the user's own
/// type.
///
/// Covers the obvious shape - a newtype or single-field struct over an owned byte buffer - and
/// emits the bytes accessor plus the wire spellings that route the type onto the serialized
/// wire (`MessageWire` for a typed publish, `ReplyShape` for the reply position), so a handler
/// returning it - or passing it to `message(..)` - publishes those bytes as they are.
///
/// A type that serializes *itself* names its format's own writer with
/// `#[wire(encode = <path>)]`, and then holds fields rather than bytes: the path is a function
/// `fn(&Self, &mut impl BufMut)`, returning either nothing or `Result<(), E>`, and the derive
/// calls it against the buffer the publish path already carries - so the value is encoded once,
/// into the buffer that leaves. Nothing here depends on the format's crate. `#[wire(prost)]` is
/// the shorthand for `prost::Message::encode`.
///
/// ```ignore
/// #[derive(Serialized)]
/// struct Export(Vec<u8>);
///
/// #[subscriber("orders", reply("orders-wire"))]
/// async fn encode(order: &Order) -> Export { /* your wire format */ }
///
/// // What a generator's config puts on every message it emits.
/// #[derive(Clone, PartialEq, prost::Message, Serialized)]
/// #[wire(prost)]
/// struct OrderDone { #[prost(uint64, tag = "1")] id: u64 }
/// ```
#[proc_macro_derive(Serialized, attributes(wire))]
pub fn derive_serialized(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    lanes::derive_serialized(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
