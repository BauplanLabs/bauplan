//! Caller identity operations.

use bauplan_api::caller_identity;
use pyo3::prelude::*;

use super::Client;
use super::exceptions::api_error;

/// The identity the client acts as.
#[pyclass(name = "CallerIdentity", module = "bauplan.schema", frozen, get_all)]
pub(crate) struct PyCallerIdentity {
    /// The username of the caller.
    username: String,
}

#[pymethods]
impl PyCallerIdentity {
    fn __repr__(&self) -> String {
        format!("CallerIdentity(username={:?})", self.username)
    }
}

impl From<caller_identity::CallerIdentity> for PyCallerIdentity {
    fn from(identity: caller_identity::CallerIdentity) -> Self {
        Self {
            username: identity.username,
        }
    }
}

#[pymethods]
impl Client {
    /// Get the identity the client acts as.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// identity = client.get_caller_identity()
    /// print(identity.username)
    /// ```
    ///
    /// Returns:
    ///     A `bauplan.schema.CallerIdentity` object.
    ///
    /// Raises:
    ///     `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
    ///     `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
    #[pyo3(signature = () -> "CallerIdentity")]
    fn get_caller_identity(&self, py: Python<'_>) -> PyResult<PyCallerIdentity> {
        let client = self.caller_identity();
        let identity = py.detach(|| client.get_caller_identity());
        Ok(identity.map_err(api_error)?.into())
    }
}
