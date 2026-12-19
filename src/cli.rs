mod branch;
mod caller_identity;
mod check;
mod checkout;
mod color;
mod commit;
mod config;
mod init;
mod job;
mod namespace;
mod paginate;
mod parameter;
mod query;
mod run;
mod table;
mod tag;
mod yaml;

use std::{io::Write as _, str::FromStr, time};

use color::*;

use anyhow::bail;
use bauplan::Profile;
use bauplan_api::branch::BranchApiClient;
use bauplan_api::caller_identity::CallerIdentityApiClient;
use bauplan_api::catalog_ref::RefApiClient;
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::JobApiClient;
use bauplan_api::namespace::NamespaceApiClient;
use bauplan_api::table::TableApiClient;
use bauplan_api::tag::TagApiClient;
use clap::{Parser, Subcommand};
use opentelemetry::trace::{SpanId, TraceFlags, TraceId};
use tracing::debug;
use ureq::middleware::MiddlewareNext;

#[derive(Debug, Parser)]
#[command(
    name = "bauplan",
    about = "The Bauplan CLI",
    version = env!("BPLN_VERSION"),
    propagate_version = true
)]
pub(crate) struct Args {
    #[command(flatten)]
    pub global: GlobalArgs,

    #[command(subcommand)]
    pub command: Command,
}

/// How to format output.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Output {
    Json,
    #[default]
    Tty,
}

impl std::fmt::Display for Output {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Output::Json => write!(f, "json"),
            Output::Tty => write!(f, "tty"),
        }
    }
}

/// A priority for a job, from 1-10, where 10 is the highest.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct Priority(u32);

impl FromStr for Priority {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let priority = s.parse::<u32>()?;
        if !(1..=10).contains(&priority) {
            bail!("Invalid priority: {}", s);
        }

        Ok(Priority(priority))
    }
}

/// key=value string pairs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyValue(String, String);

impl FromStr for KeyValue {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((left, right)) = s.split_once('=') else {
            bail!("Invalid key=value pair: {}", s);
        };

        Ok(KeyValue(left.to_owned(), right.to_owned()))
    }
}

#[derive(Debug, clap::Args)]
#[command(next_help_heading = "Global Options")]
pub(crate) struct GlobalArgs {
    /// Name of the profile to use
    #[arg(long, short = 'P', global = true)]
    pub profile: Option<String>,
    /// Name of the catalog to use [default: catalog of the profile]
    #[arg(long, global = true)]
    pub catalog: Option<String>,
    /// Output format
    #[arg(long, short = 'O', global = true, default_value_t = Output::default())]
    pub output: Output,
    /// Timeout in seconds for each HTTP request
    #[arg(
        long,
        global = true,
        default_value_t = 30,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub client_timeout: u32,
    /// Print verbose logs
    #[arg(long, short = 'v', global = true)]
    pub verbose: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Print version.
    Version,
    /// Show the identity the CLI acts as
    CallerIdentity,
    /// Check a project for errors and warnings without running it
    Check(check::CheckArgs),
    /// Execute a bauplan run
    Run(run::RunArgs),
    /// Manage branches
    Branch(branch::BranchArgs),
    /// Manage tags
    Tag(tag::TagArgs),
    /// Show commit history for a ref
    Commit(commit::CommitArgs),
    /// Manage namespaces
    Namespace(namespace::NamespaceArgs),
    /// Manage tables
    Table(table::TableArgs),
    /// Run an SQL query
    Query(query::QueryArgs),
    /// Manage project parameters
    Parameter(parameter::ParameterArgs),
    /// Configure Bauplan CLI settings
    Config(config::ConfigArgs),
    /// Manage jobs
    Job(job::JobArgs),
    /// Set the active branch
    Checkout(checkout::CheckoutArgs),
    /// Initialize a new bauplan project
    Init(init::InitArgs),
}

pub(crate) struct Cli {
    pub(crate) profile: Profile,
    pub(crate) global: GlobalArgs,
    /// Every request through it carries the api key and the trace of this
    /// invocation.
    pub(crate) agent: ureq::Agent,
}

pub(crate) fn run(args: Args) -> anyhow::Result<()> {
    // Some commands don't require any config.
    match args.command {
        Command::Version => {
            writeln!(std::io::stdout().lock(), "bauplan {}", env!("BPLN_VERSION"))?;
            return Ok(());
        }
        Command::Config(config_args) => return config::handle(config_args, args.global),
        Command::Init(init_args) => return init::handle(init_args),
        Command::Parameter(params) => return parameter::handle(params, args.global.output),
        _ => (),
    }

    let profile = if let Some(name) = args.global.profile.as_deref() {
        Profile::from_env(name)
    } else {
        Profile::from_default_env()
    };

    let mut profile = profile?.with_ua_product("bauplan-cli");
    if let Some(catalog) = args.global.catalog.clone() {
        profile = profile.with_catalog(catalog);
    }
    profile.validate()?;

    let trace_id = TraceId::from(rand::random::<u128>());
    debug!(%trace_id, "cli invocation");

    let authorization = profile.authorization()?;

    let middleware = move |mut req: http::Request<ureq::SendBody<'_>>, next: MiddlewareNext<'_>| {
        let headers = req.headers_mut();
        if let Some(authorization) = &authorization {
            headers.insert(http::header::AUTHORIZATION, authorization.clone());
        }
        headers.insert("traceparent", traceparent(trace_id).parse().unwrap());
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
        .timeout_global(Some(time::Duration::from_secs(
            args.global.client_timeout.into(),
        )))
        .middleware(middleware);
    let agent = ureq::Agent::new_with_config(cfg.build());

    let cli = Cli {
        profile,
        global: args.global,
        agent,
    };

    match args.command {
        Command::Version => unreachable!(),
        Command::Config(_) => unreachable!(),
        Command::Init(_) => unreachable!(),
        Command::Parameter(_) => unreachable!(),
        Command::CallerIdentity => caller_identity::handle(&cli),
        Command::Check(_) => bail!("check is not implemented yet"),
        Command::Run(_) => bail!("run is not implemented yet"),
        Command::Branch(args) => branch::handle(&cli, args),
        Command::Tag(args) => tag::handle(&cli, args),
        Command::Commit(args) => commit::handle(&cli, args),
        Command::Namespace(args) => namespace::handle(&cli, args),
        Command::Table(args) => table::handle(&cli, args),
        Command::Query(_) => bail!("query is not implemented yet"),
        Command::Job(args) => job::handle(&cli, args),
        Command::Checkout(args) => checkout::handle(&cli, args),
    }
}

impl Cli {
    /// The active branch, or `main` when the profile has none.
    pub(crate) fn active_branch(&self) -> &str {
        self.profile.active_branch.as_deref().unwrap_or("main")
    }

    pub(crate) fn branches(&self) -> BranchApiClient {
        BranchApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    pub(crate) fn caller_identity(&self) -> CallerIdentityApiClient {
        CallerIdentityApiClient::with_transport(
            self.profile.api_endpoint.to_string(),
            self.agent.clone(),
        )
    }

    pub(crate) fn tags(&self) -> TagApiClient {
        TagApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    pub(crate) fn tables(&self) -> TableApiClient {
        TableApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    pub(crate) fn refs(&self) -> RefApiClient {
        RefApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    pub(crate) fn jobs(&self) -> JobApiClient {
        JobApiClient::with_transport(self.profile.api_endpoint.to_string(), self.agent.clone())
    }

    pub(crate) fn namespaces(&self) -> NamespaceApiClient {
        NamespaceApiClient::with_transport(
            self.profile.api_endpoint.to_string(),
            self.agent.clone(),
        )
    }

    /// When the server does not find the active branch, adds a tip to switch
    /// branch.
    pub(crate) fn with_active_branch_tip(
        &self,
        ref_name: &str,
        err: impl std::error::Error + Send + Sync + 'static,
    ) -> anyhow::Error {
        let is_active = self.profile.active_branch.as_deref() == Some(ref_name);
        if !is_active || ref_name == "main" {
            return err.into();
        }

        anyhow::anyhow!(
            "{err} It is your active branch.\n\n\
             {GREEN}TIP:{GREEN:#} To switch to another branch, run:\n\
             \tbauplan checkout main"
        )
    }
}

/// A W3C `traceparent` header value for the trace of this invocation and a
/// fresh span.
/// See <https://www.w3.org/TR/trace-context/#traceparent-header>.
fn traceparent(trace_id: TraceId) -> String {
    let span_id = SpanId::from(rand::random::<u64>());
    format!(
        "00-{trace_id}-{span_id}-{:02x}",
        TraceFlags::SAMPLED.to_u8()
    )
}

/// The error of an api call. When the body is not an error of the endpoint, we
/// still show the message of the server, if it has one.
pub(crate) fn api_error<E>(err: ClientError<E>) -> anyhow::Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    #[derive(serde::Deserialize)]
    struct Envelope {
        message: String,
    }

    if let ClientError::Unexpected { body, .. } = &err
        && let Ok(Envelope { message }) = serde_json::from_slice(body)
    {
        return anyhow::Error::msg(message);
    }

    err.into()
}

#[cfg(test)]
mod test {
    use anyhow::bail;
    use clap::{CommandFactory, Parser};

    /// Collect all example invocations from `after_long_help` across every
    /// subcommand, then run it through the arg parsing.
    #[test]
    fn parse_examples() -> anyhow::Result<()> {
        let cmd = super::Args::command();
        let mut examples = Vec::new();
        collect_examples(&cmd, &mut examples);

        assert!(!examples.is_empty(), "found no examples to validate");

        let mut failures = Vec::new();
        for (path, line) in &examples {
            let Some(args) = shlex::split(line) else {
                bail!("{path}: failed to shell-split: {line}");
            };

            if let Err(e) = super::Args::try_parse_from(&args) {
                failures.push(format!("{path}: {line}\n  {e}"));
            }
        }

        if !failures.is_empty() {
            panic!(
                "{} example(s) failed to parse:\n\n{}",
                failures.len(),
                failures.join("\n\n")
            );
        }

        Ok(())
    }

    fn collect_examples(cmd: &clap::Command, out: &mut Vec<(String, String)>) {
        if let Some(help) = cmd.get_after_long_help() {
            let help = help.to_string();
            for line in help.lines() {
                let trimmed = line.trim();
                if trimmed.starts_with("bauplan") {
                    out.push((cmd.get_name().to_string(), trimmed.to_string()));
                }
            }
        }

        for sub in cmd.get_subcommands() {
            collect_examples(sub, out);
        }
    }
}
