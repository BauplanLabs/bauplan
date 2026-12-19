//! A client for [Bauplan](https://bauplanlabs.com).

#![warn(
    anonymous_parameters,
    missing_copy_implementations,
    missing_debug_implementations,
    missing_docs,
    nonstandard_style,
    rust_2018_idioms,
    single_use_lifetimes,
    trivial_casts,
    trivial_numeric_casts,
    unreachable_pub,
    unused_extern_crates,
    unused_qualifications,
    variant_size_differences
)]

mod config;

pub mod diagnostic;
pub mod job;
pub mod project;
pub mod query;
pub mod run;

pub use config::Profile;

#[cfg(feature = "python")]
mod python;
