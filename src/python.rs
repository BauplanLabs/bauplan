//! Python bindings for the Bauplan client.

use std::time;

use pyo3::{exceptions::PyValueError, prelude::*};

mod branch;
mod commit;
mod exceptions;
mod info;
pub(crate) mod job;
mod namespace;
mod paginate;
mod query;
mod refs;
mod run;
mod schema;
mod state;
mod table;
mod tag;

use crate::{ApiError, ApiErrorKind, ApiRequest, ApiResponse, Profile};

#[derive(Debug, thiserror::Error)]
enum ClientError {
    #[error("error building request")]
    Validation(#[from] http::Error),
    #[error("transport error: {0}")]
    Transport(#[from] ureq::Error),
    #[error(transparent)]
    Api(#[from] ApiError),
}

impl ClientError {
    pub(crate) fn kind(&self) -> Option<&ApiErrorKind> {
        match self {
            ClientError::Api(ae) => ae.kind(),
            _ => None,
        }
    }
}

/// A client for the Bauplan API.
///
/// #### Using the client
///
/// ```python
/// import bauplan
/// client = bauplan.Client()
///
/// # query the table and return result set as an arrow Table
/// my_table = client.query('SELECT avg(Age) AS average_age FROM bauplan.titanic limit 1', ref='main')
///
/// # efficiently cast the table to a pandas DataFrame
/// df = my_table.to_pandas()
/// ```
///
/// #### Notes on authentication
///
/// ```python
/// # by default, authenticate from BAUPLAN_API_KEY >> BAUPLAN_PROFILE >> ~/.bauplan/config.yaml
/// client = bauplan.Client()
/// # client used ~/.bauplan/config.yaml profile 'default'
///
/// import os
/// os.environ['BAUPLAN_PROFILE'] = "someprofile"
/// client = bauplan.Client()
/// # >> client now uses profile 'someprofile'
///
/// os.environ['BAUPLAN_API_KEY'] = "mykey"
/// client = bauplan.Client()
/// # >> client now authenticates with api_key value "mykey", because api key > profile
///
/// # specify authentication directly - this supersedes BAUPLAN_API_KEY in the environment
/// client = bauplan.Client(api_key='MY_KEY')
///
/// # specify a profile from ~/.bauplan/config.yaml - this supersedes BAUPLAN_PROFILE in the environment
/// client = bauplan.Client(profile='default')
/// ```
///
/// #### Handling Exceptions
///
/// Catalog operations (branch, tag, namespace and table methods) raise a subclass of
/// `bauplan.exceptions.BauplanHTTPError` matching the HTTP status code:
///
/// - 400: `bauplan.exceptions.BadRequestError` (e.g. `InvalidRefError`)
/// - 401: `bauplan.exceptions.UnauthorizedError`
/// - 403: `bauplan.exceptions.ForbiddenError`
/// - 404: `bauplan.exceptions.NotFoundError` (e.g. `TableNotFoundError`)
/// - 405: `bauplan.exceptions.MethodNotAllowedError`
/// - 409: `bauplan.exceptions.ConflictError` (e.g. `MergeConflictError`)
/// - 429: `bauplan.exceptions.TooManyRequestsError`
/// - 500: `bauplan.exceptions.InternalError`
/// - 502: `bauplan.exceptions.BadGatewayError`
/// - 503: `bauplan.exceptions.ServiceUnavailableError`
/// - 504: `bauplan.exceptions.GatewayTimeoutError`
///
/// Jobs like `run` and `import_data` return a state object instead. A failed job doesn't
/// raise; check `state.job_status` and `state.error`. `bauplan.exceptions.BauplanJobError`
/// is only raised if the job can't be submitted or times out.
///
/// `query`, `scan` and `query_to_*` return the results directly and raise
/// `bauplan.exceptions.BauplanQueryError` if the query fails.
///
/// #### Logging
///
/// You can use python's standard logging apparatus to tap logs from the client:
///
/// ```python
/// import logging
///
/// # Enable debug logs from the Bauplan client.
/// logging.basicConfig()
/// logging.getLogger("bauplan").setLevel(logging.DEBUG)
///
/// client = bauplan.Client()
/// client.query("SELECT count(*) FROM titanic", ref="main")
/// ```
///
/// #### Pagination
///
/// Methods like `get_branches` and `get_tables` return a lazy paginating iterator:
///
/// ```python
/// #! client = bauplan.Client()
/// for branch in client.get_branches():
///     ...
/// ```
///
/// As a general rule, you should try to avoid eagerly evaluating them, as the lists can be very large.
///
/// ```python
/// #! client = bauplan.Client()
/// # Don't do this!
/// branches = list(client.get_branches())
/// ```
///
/// ## Examples
///
/// ```python
/// #! client = bauplan.Client()
/// state = client.run("./my_pipeline")
/// if state.job_status != "SUCCESS":
///     ...
/// ```
///
/// Parameters:
///     profile: The Bauplan config profile name to use to determine api_key.
///     api_key: Your unique Bauplan API key; mutually exclusive with `profile`. If not provided, fetch precedence is 1) environment `BAUPLAN_API_KEY` 2) ~/.bauplan/config.yaml
///     client_timeout: The client timeout in seconds for all the requests.
///     config_file_path: The path to the Bauplan config file to use. If not provided, ~/.bauplan/config.yaml will be used. Note that this disables any environment-based configuration.
#[pyclass(module = "bauplan")]
pub(crate) struct Client {
    pub(crate) profile: Profile,
    pub(crate) agent: ureq::Agent,
}

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (
            profile = None,
            api_key = None,
            client_timeout = None,
            config_file_path = None,
        ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        profile: Option<&str>,
        api_key: Option<String>,
        client_timeout: Option<u64>,
        config_file_path: Option<&str>,
    ) -> PyResult<Self> {
        let profile = if let Some(p) = config_file_path {
            Profile::read(p, profile)
        } else if let Some(name) = profile {
            Profile::from_env(name)
        } else {
            Profile::from_default_env()
        };

        let mut profile = profile
            .map_err(|e| PyValueError::new_err(e.to_string()))?
            .with_ua_product("bauplan-pysdk");
        if let Some(api_key) = api_key {
            profile = profile.with_api_key(api_key);
        }

        profile
            .validate()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        // TODO: The old PySDK had DEFAULT_API_CALL_TIMEOUT_SECONDS = 30.
        // This is almost certainly way too long.
        let client_timeout = client_timeout
            .map(time::Duration::from_secs)
            .unwrap_or(time::Duration::from_secs(30));

        let cfg = ureq::config::Config::builder()
            .http_status_as_error(false)
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                    .build(),
            )
            .timeout_global(Some(client_timeout));
        let agent = ureq::Agent::new_with_config(cfg.build());

        Ok(Self { profile, agent })
    }
}

#[allow(clippy::result_large_err)]
fn roundtrip<T: ApiRequest>(
    py: Python<'_>,
    req: T,
    profile: &Profile,
    agent: &ureq::Agent,
) -> Result<T::Response, ClientError>
where
    T::Response: Send,
{
    let req = req.into_request(profile)?;
    py.detach(|| {
        let resp = agent.run(req)?.map(ureq::Body::into_reader);
        Ok(<T::Response as ApiResponse>::from_response(resp)?)
    })
}

#[pymodule]
mod _internal {
    use pyo3::prelude::*;

    // Client
    #[pymodule_export]
    use super::Client;

    // Submodules
    #[pymodule_export]
    use super::exceptions::exceptions;
    #[pymodule_export]
    use super::schema::schema;
    #[pymodule_export]
    use super::state::state;

    // Info
    #[pymodule_export]
    use super::info::PyInfoState as InfoState;
    #[pymodule_export]
    use super::info::PyOrganizationInfo as OrganizationInfo;
    #[pymodule_export]
    use super::info::PyRunnerNodeInfo as RunnerNodeInfo;
    #[pymodule_export]
    use super::info::PyUserInfo as UserInfo;

    // Register submodules in sys.modules so that
    // `from bauplan._internal.schema import X` works.
    #[pymodule_init]
    fn init(m: &Bound<'_, PyModule>) -> PyResult<()> {
        pyo3_log::Logger::new(m.py(), pyo3_log::Caching::LoggersAndLevels)?
            .filter(log::LevelFilter::Off)
            .filter_target("bauplan".to_owned(), log::LevelFilter::Trace)
            .install()
            .ok();

        m.add("__version__", env!("CARGO_PKG_VERSION"))?;

        let sys = m.py().import("sys")?;
        let modules = sys.getattr("modules")?;
        let name = m.name()?;

        for sub in ["exceptions", "schema", "state"] {
            let submod = m.getattr(sub)?;
            modules.set_item(format!("{name}.{sub}"), &submod)?;
        }

        Ok(())
    }
}
