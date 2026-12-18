//! The public Bauplan API, as gropius traits.
//!
//! The `client-reqwest` or the `client-ureq` feature generates the clients,
//! on top of `reqwest` or `ureq`. The `arrow` feature converts the arrow
//! schemas of the api from and to the ones of `arrow-schema`.

pub mod arrow_schema;
pub mod branch;
pub mod caller_identity;
pub mod catalog;
pub mod catalog_ref;
pub mod diagnostic;
pub mod error;
pub mod model;
pub mod namespace;
pub mod pagination;
pub mod public_key;
pub mod table;
pub mod tag;

pub use gropius;
