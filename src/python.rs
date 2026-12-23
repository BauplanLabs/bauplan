//! Python bindings for the Bauplan client.

use std::time;

use pyo3::{
    exceptions::{PyOverflowError, PyValueError},
    prelude::*,
};
use ureq::middleware::MiddlewareNext;

mod branch;
mod caller_identity;
mod commit;
mod diff;
mod exceptions;
pub(crate) mod job;
mod namespace;
mod paginate;
mod query;
mod run;
mod schema;
mod state;
mod table;
mod tag;

use bauplan_api::{
    branch::BranchApiClient, caller_identity::CallerIdentityApiClient, catalog_ref::RefApiClient,
    job::JobApiClient, namespace::NamespaceApiClient, table::TableApiClient, tag::TagApiClient,
};

use self::exceptions::BauplanError;
use crate::Profile;

/// A client for the Bauplan API.
///
/// #### Using the client
///
/// ```python
/// import bauplan
/// client = bauplan.Client()
///
/// result = client.query("SELECT avg(Age) AS average_age FROM bauplan.titanic", ref="main")
/// table = result.to_arrow().read_all()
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
/// Catalog and job methods raise a subclass of
/// `bauplan.exceptions.BauplanAPIError`, one for each type of error, like
/// `TableNotFoundError`. Each method lists the ones it raises, and every method can
/// also raise `InternalError` and `ServiceUnavailableError`.
///
/// Every HTTP error is a `bauplan.exceptions.BauplanStatusError`, with the `status` of
/// the response. For an error without a type we know, like a 502 from a proxy or an
/// error added after this release, we raise `BauplanStatusError` itself. To retry a
/// temporary error, catch `BauplanStatusError` and check its `status`, like 502, 503
/// or 504.
///
/// If planning a run or query fails, `bauplan.exceptions.PlanningFailedError`
/// gives you the `job_id` and `diagnostics`.
///
/// If a run fails during execution, check `job.failure`, `job.diagnostics`
/// and the errors on `job.tasks`.
///
/// `import_data` returns a state object. Check `state.job_status` and `state.error`
/// for import failures. `bauplan.exceptions.BauplanJobError` is only raised if
/// the import can't be submitted or times out.
///
/// `query` and `query_to_*` raise
/// `bauplan.exceptions.BauplanQueryError` if the query fails during execution.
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
/// client.query("SELECT count(*) FROM bauplan.titanic", ref="main").to_arrow().read_all()
/// ```
///
/// #### Pagination
///
/// Methods like `list_branches` and `list_tables` return a lazy paginating iterator:
///
/// ```python
/// #! client = bauplan.Client()
/// for branch in client.list_branches():
///     ...
/// ```
///
/// As a general rule, you should try to avoid eagerly evaluating them, as the lists can be very large.
///
/// ```python
/// #! client = bauplan.Client()
/// # Don't do this!
/// branches = list(client.list_branches())
/// ```
///
/// ## Examples
///
/// ```python
/// #! client = bauplan.Client()
/// job = client.run("./my_pipeline", ref="username.dev_branch")
/// if job.status == bauplan.JobStatus.FAILED:
///     print(job.failure)
/// ```
///
/// Parameters:
///     profile: The name of the Bauplan configuration profile to use.
///     config_file_path: The path to the Bauplan config file. If not provided, we use ~/.bauplan/config.yaml. If provided, we ignore environment variables.
///     api_key: Your Bauplan API key. If not provided, we use `BAUPLAN_API_KEY`, then the key configured in the profile.
///     catalog: The name of the catalog to use. If not provided, we use `BAUPLAN_CATALOG`, then the catalog configured in the profile, then `default`.
///     client_timeout: Timeout in seconds for each HTTP request. Must be positive. Defaults to `30`.
#[pyclass(module = "bauplan")]
pub(crate) struct Client {
    pub(crate) profile: Profile,
    /// Every request through it carries the api key.
    pub(crate) agent: ureq::Agent,
}

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (
        *,
        profile = None,
        config_file_path = None,
        api_key = None,
        catalog = None,
        client_timeout = 30,
    ))]
    fn new(
        profile: Option<&str>,
        config_file_path: Option<&str>,
        api_key: Option<String>,
        catalog: Option<String>,
        client_timeout: i64,
    ) -> PyResult<Self> {
        if client_timeout <= 0 {
            return Err(PyValueError::new_err("client_timeout must be positive"));
        }
        let client_timeout = u32::try_from(client_timeout)
            .map_err(|_| PyOverflowError::new_err("client_timeout is too large"))?;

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
        if let Some(catalog) = catalog {
            profile = profile.with_catalog(catalog);
        }

        profile
            .validate()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        let authorization = profile.authorization().map_err(BauplanError::new_err)?;

        let middleware = move |mut req: http::Request<ureq::SendBody<'_>>,
                               next: MiddlewareNext<'_>| {
            if let Some(authorization) = &authorization {
                req.headers_mut()
                    .insert(http::header::AUTHORIZATION, authorization.clone());
            }
            next.handle(req)
        };

        let cfg = ureq::config::Config::builder()
            // Allows error responses to be parsed.
            .http_status_as_error(false)
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                    .build(),
            )
            .user_agent(&profile.user_agent)
            .timeout_global(Some(time::Duration::from_secs(client_timeout.into())))
            .middleware(middleware);
        let agent = ureq::Agent::new_with_config(cfg.build());

        Ok(Self { profile, agent })
    }
}

impl Client {
    fn branches(&self) -> BranchApiClient {
        BranchApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    fn caller_identity(&self) -> CallerIdentityApiClient {
        CallerIdentityApiClient::with_transport(
            self.profile.api_endpoint.to_string(),
            self.agent.clone(),
        )
    }

    fn jobs(&self) -> JobApiClient {
        JobApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    fn namespaces(&self) -> NamespaceApiClient {
        NamespaceApiClient::with_transport(
            self.profile.api_endpoint.to_string(),
            self.agent.clone(),
        )
    }

    fn tables(&self) -> TableApiClient {
        TableApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    fn tags(&self) -> TagApiClient {
        TagApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    fn refs(&self) -> RefApiClient {
        RefApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }
}

#[pymodule]
mod _internal {
    use pyo3::prelude::*;

    // Client
    #[pymodule_export]
    use super::Client;
    #[pymodule_export]
    use super::query::QueryResult;

    // Submodules
    #[pymodule_export]
    use super::exceptions::exceptions;
    #[pymodule_export]
    use super::schema::schema;
    #[pymodule_export]
    use super::state::state;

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
