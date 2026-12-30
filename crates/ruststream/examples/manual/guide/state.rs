//! What the shop's subscribers share, without the `macros` feature: the field projections
//! `#[derive(FromRef)]` would write are spelled out.

use std::sync::Arc;

use ruststream::memory::prelude::*;

use crate::notifications::{MailError, Mailer};
use crate::payments::PaymentProvider;

// --8<-- [start:state]
/// The app's state: each field reaches a subscriber as `State<FieldType>`.
pub(crate) struct Shop<G> {
    pub(crate) gateway: Arc<G>,
    pub(crate) mailer: Arc<Mailer>,
}

// What `#[derive(FromRef)]` writes for each field: `State<Arc<G>>` resolves through it.
impl<G: PaymentProvider> FromRef<Shop<G>> for Arc<G> {
    fn from_ref(shop: &Shop<G>) -> Self {
        shop.gateway.clone()
    }
}

impl<G> FromRef<Shop<G>> for Arc<Mailer> {
    fn from_ref(shop: &Shop<G>) -> Self {
        shop.mailer.clone()
    }
}

impl<G: PaymentProvider> Shop<G> {
    /// Opens the clients. The app runs it once, before the first subscription opens; an error
    /// stops the startup.
    pub(crate) async fn open(gateway: G) -> Result<Self, MailError> {
        Ok(Self {
            gateway: Arc::new(gateway),
            mailer: Arc::new(Mailer::connect("smtp://mail.internal:25").await?),
        })
    }
}
// --8<-- [end:state]
