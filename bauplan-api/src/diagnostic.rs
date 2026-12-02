//! Errors, warnings and tips about the source code of a project.

use std::{ops::Range, path::PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The severity of a diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// A fatal error.
    Error,
    /// A deprecation warning or similar.
    Warning,
    /// A suggestion for the user.
    Tip,
}

/// A pointer to the source.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SourceRef {
    /// The path to the source.
    pub filepath: PathBuf,
    /// The byte offset to underline.
    pub span: Range<usize>,
    /// The label to display (eg "here").
    pub label: String,
}

/// An error, warning, or tip to display to the user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Diagnostic {
    /// The severity of the diagnostic.
    pub kind: Severity,
    /// The message to display.
    pub message: String,
    /// Any related source code to snippet.
    pub source: Vec<SourceRef>,
    /// Any additional help text.
    pub help: Option<String>,
}
