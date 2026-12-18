//! Caller identity endpoint.

use gropius::Request;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{ErrorEnvelope, GenericError};

/// The identity a request acts as.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct CallerIdentity {
    /// The username of the caller.
    pub username: String,
}

/// API error returned by `get_caller_identity`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetCallerIdentityError {
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// Caller identity operations.
#[gropius::api(tags = ["caller-identity"], client(cfg(any(feature = "client-reqwest", feature = "client-ureq"))))]
pub trait CallerIdentityApi {
    /// Get the identity the request acts as.
    #[endpoint(GET, "/v1/caller-identity")]
    async fn get_caller_identity(
        &self,
        req: Request,
    ) -> Result<CallerIdentity, GetCallerIdentityError>;
}
