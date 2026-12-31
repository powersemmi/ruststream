// A local router generic over its broker mounts a reply and a handler with an `Out` slot, with
// and without a transform, and no bound says a word about headers.
use ruststream::memory::local::LocalMemoryBroker;
use ruststream::runtime::{
    ContextKind, HandlerOutcome, Out, Outgoing as Message, PublishTransform, Reads, Router,
    RouterDef,
};
use ruststream::{
    AddressedCopies, Broker, Connected, DefaultPublish, Deserialized, OutSlot, Outgoing,
    PublishPolicy, Publisher, Serialized, Subscribe, subscriber,
};

#[derive(Deserialized)]
struct Reading<'a>(&'a [u8]);

#[derive(Outgoing, Serialized)]
#[outgoing(name = "mirrored")]
struct Mirrored([u8; 1]);

#[derive(OutSlot)]
#[publishes(Mirrored)]
struct Mirror;

#[derive(Clone)]
struct Untouched;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Untouched {
    type Destination = Reads;

    fn apply(&self, _: &mut Message<'_>, _: &mut Option<Options>, _: &K::View<'_>) {}
}

#[subscriber("orders", reply("mirrored"))]
async fn confirm(_reading: &Reading<'_>) -> Mirrored {
    Mirrored([1])
}

#[subscriber("mirror")]
async fn mirror(_reading: &Reading<'_>, Out(out): Out<impl Publisher, Mirror>) -> HandlerOutcome {
    match out.message(&Mirrored([1])).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("transformed")]
async fn transformed(
    _reading: &Reading<'_>,
    Out(out): Out<impl Publisher, Mirror>,
) -> HandlerOutcome {
    match out.message(&Mirrored([1])).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

fn mirrors<B>() -> impl RouterDef<B>
where
    B: Broker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies>,
    <Connected<B> as DefaultPublish>::Policy: 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live: Publisher,
{
    Router::local()
        .include(confirm)
        .include(mirror)
        .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
        .include(transformed)
        .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
        .transform(Untouched)
        .build()
}

fn main() {
    let _ = mirrors::<LocalMemoryBroker<4>>();
}
