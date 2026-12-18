//! Public key endpoint.

use gropius::Request;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{ErrorEnvelope, GenericError};

/// The organization's public key for encrypting secret parameters.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct PublicKey {
    /// The name of the key, usually a KMS ARN.
    pub name: String,
    /// The RSA public key in PEM format.
    pub pem: String,
}

/// API error returned by `get_public_key`.
#[derive(Debug, displaydoc::Display, thiserror::Error, gropius::ApiError, ErrorEnvelope)]
pub enum GetPublicKeyError {
    /// No public key to encrypt secret values with.
    #[api_error(404)]
    PublicKeyNotFound,
    /// A generic error.
    #[api_error(transparent)]
    Generic(#[from] GenericError),
}

/// Public key operations.
#[gropius::api(tags = ["public-key"], client(cfg(any(feature = "client-reqwest", feature = "client-ureq"))))]
pub trait PublicKeyApi {
    /// Get the public key to encrypt secret values with.
    #[endpoint(GET, "/v1/public-key")]
    async fn get_public_key(&self, req: Request) -> Result<PublicKey, GetPublicKeyError>;
}
