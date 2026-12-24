//! The service of `examples/naming_transform.rs` written without the `macros` feature. The
//! transform is the same code in both forms; only the handler and its mounting differ.
//!
//! ```text
//! cargo test --example manual_naming_transform --no-default-features --features testing,memory,json,tokio
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::future::ready;

use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishContext};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct CallbackRequest {
    id: u64,
}

impl OutgoingDestination for CallbackRequest {
    type Form = CallerName;
}

impl MessageHeaders for CallbackRequest {
    type Contract = NoHeaders;
}

/// Declares no destination, so the reply position offers the naming right.
#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct CallbackResponse {
    id: u64,
}

impl OutgoingDestination for CallbackResponse {
    type Form = CallerName;
}

impl MessageHeaders for CallbackResponse {
    type Contract = NoHeaders;
}

// --8<-- [start:transform]
/// Sends the response to the channel the request names in its `callback` header. The header's bytes
/// become the destination as they are: one UTF-8 check, no copy.
#[derive(Clone)]
struct ToCallback;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToCallback {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(callback) = cx.headers().get_shared("callback")
            && let Ok(name) = Str::try_from(callback)
        {
            out.set_name(name);
        }
    }
}
// --8<-- [end:transform]

// --8<-- [start:app]
struct Respond;

impl Handle<CallbackRequest, CallbackResponse> for Respond {
    fn handle(
        &self,
        request: &CallbackRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<CallbackResponse, HandlerOutcome>> {
        ready(Ok(CallbackResponse { id: request.id }))
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("responses", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        // `"responses"` is the fallback, and what the generated document reports.
        b.include(
            subscriber("requests", Respond)
                .reply()
                .to("responses")
                .build(),
        )
        .out_reply(Publish)
        .transform(ToCallback)
    })
}
// --8<-- [end:app]

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{CallbackRequest, CallbackResponse, app};

    #[tokio::test]
    async fn the_response_goes_to_the_callback_the_request_named() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        let mut headers = HeaderMap::new();
        headers.insert("callback", "callbacks.7");
        broker
            .message(&CallbackRequest { id: 7 })
            .to("requests")
            .with_headers(headers)
            .publish()
            .await?;

        broker
            .published::<CallbackResponse>("callbacks.7")
            .assert_called_once()
            .with(&CallbackResponse { id: 7 });
        broker
            .published::<CallbackResponse>("responses")
            .assert_not_called();
        Ok(())
    }

    #[tokio::test]
    async fn a_request_that_names_no_callback_gets_its_response_on_the_fallback()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&CallbackRequest { id: 8 })
            .to("requests")
            .publish()
            .await?;

        broker
            .published::<CallbackResponse>("responses")
            .assert_called_once()
            .with(&CallbackResponse { id: 8 });
        Ok(())
    }
}
