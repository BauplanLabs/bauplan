use std::{
    io::{Write, stdout},
    path::PathBuf,
};

use anyhow::bail;
use bauplan_api::gropius::client::ClientError;
use bauplan_api::job::CheckRunJobError;
use bauplan_api::model::CatalogContext;

use crate::cli::{Cli, CliExamples, KeyValue, Output, api_error, job, parameter};

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Check the project in the current directory
  bauplan check

  # Check the project on a specific branch with a parameter
  bauplan check --ref main --param env=prod
"))]
pub(crate) struct CheckArgs {
    /// Path to the root Bauplan project directory
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
    /// Branch, tag or full commit hash to check against [default: active branch]
    #[arg(short, long, alias = "branch")]
    pub r#ref: Option<String>,
    /// Namespace for unqualified table names [default: bauplan]
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Set a project parameter. Format: key=value. Can be used multiple times.
    #[arg(long, action = clap::ArgAction::Append)]
    pub param: Vec<KeyValue>,
}

pub(crate) fn handle(cli: &Cli, args: CheckArgs) -> anyhow::Result<()> {
    let project = parameter::load_project(&args.project_dir)?;
    let at_ref = args.r#ref.as_deref().unwrap_or(cli.active_branch());
    let context = CatalogContext {
        catalog: cli.profile.catalog.clone(),
        r#ref: at_ref.to_owned(),
        namespace: args.namespace,
    };

    let parameters = parameter::resolve_parameters(&project, args.param)?;
    let request = bauplan::run::check_request(context, parameters);
    let (boundary, parts) = bauplan::run::body(&project, request)?;
    let check = match cli.jobs().check_run_job(&boundary, parts) {
        Ok(check) => check,
        Err(ClientError::Api(err @ CheckRunJobError::RefNotFound { .. })) => {
            return Err(cli.with_active_branch_tip(at_ref, err));
        }
        Err(err) => return Err(api_error(err)),
    };

    match cli.global.output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &check)?;
            writeln!(out)?;
        }
        Output::Tty => {
            job::print_diagnostics(&check.diagnostics)?;
            if check.success {
                eprintln!("Project check passed.");
            }
        }
    }

    if !check.success {
        bail!("project check failed");
    }
    Ok(())
}
