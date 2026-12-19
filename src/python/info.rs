//! Info operations.

use pyo3::{exceptions::PyNotImplementedError, prelude::*};

use super::Client;

#[pyclass(name = "RunnerNodeInfo", module = "bauplan")]
#[derive(Debug, Clone)]
pub(crate) struct PyRunnerNodeInfo {
    #[pyo3(get)]
    hostname: String,
}

#[pyclass(name = "OrganizationInfo", module = "bauplan")]
#[derive(Debug, Clone)]
pub(crate) struct PyOrganizationInfo {
    #[pyo3(get)]
    id: String,
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    slug: String,
    #[pyo3(get)]
    default_parameter_secret_key: Option<String>,
    #[pyo3(get)]
    default_parameter_secret_public_key: Option<String>,
}

#[pyclass(name = "UserInfo", module = "bauplan")]
#[derive(Debug, Clone)]
pub(crate) struct PyUserInfo {
    #[pyo3(get)]
    id: String,
    #[pyo3(get)]
    username: String,
    #[pyo3(get)]
    first_name: String,
    #[pyo3(get)]
    last_name: String,
}

#[pymethods]
impl PyRunnerNodeInfo {
    fn __repr__(&self) -> String {
        format!("RunnerNodeInfo(hostname={:?})", self.hostname)
    }
}

#[pymethods]
impl PyOrganizationInfo {
    fn __repr__(&self) -> String {
        format!("OrganizationInfo(id={:?}, name={:?})", self.id, self.name,)
    }
}

#[pymethods]
impl PyUserInfo {
    #[getter]
    fn full_name(&self) -> String {
        format!("{} {}", self.first_name, self.last_name)
    }

    fn __repr__(&self) -> String {
        format!(
            "UserInfo(username={:?}, name={:?})",
            self.username,
            self.full_name(),
        )
    }
}

#[pymethods]
impl PyInfoState {
    fn __repr__(&self) -> String {
        format!(
            "InfoState(user={:?}, organization={:?})",
            self.user.username, self.organization.name,
        )
    }
}

#[pyclass(name = "InfoState", module = "bauplan")]
#[derive(Debug, Clone)]
pub(crate) struct PyInfoState {
    #[pyo3(get)]
    client_version: String,
    #[pyo3(get)]
    organization: PyOrganizationInfo,
    #[pyo3(get)]
    user: PyUserInfo,
    #[pyo3(get)]
    runners: Vec<PyRunnerNodeInfo>,
}

#[pymethods]
#[expect(unused_variables)]
impl Client {
    /// Fetch organization & account information.
    ///
    /// ```python
    /// import bauplan
    /// client = bauplan.Client()
    ///
    /// info = client.info()
    /// print(info.user.username)
    /// print(info.organization.name)
    /// ```
    ///
    /// Parameters:
    ///     client_timeout: timeout in seconds.
    ///
    /// Returns:
    ///     A `bauplan.InfoState` object containing organization, user, and runner information.
    #[pyo3(signature = (*, client_timeout: "int | None" = None) -> "InfoState")]
    fn info(&self, client_timeout: Option<u64>) -> PyResult<PyInfoState> {
        Err(PyNotImplementedError::new_err(
            "info is not implemented yet",
        ))
    }
}
