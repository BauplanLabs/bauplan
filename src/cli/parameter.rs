use std::{
    collections::BTreeMap,
    io::{Write, stdout},
    path::{Path, PathBuf},
};

use anyhow::{Context as _, anyhow, bail};
use bauplan::project::{ParameterDefault, ParameterType, ParameterValue, ProjectFile};
use bauplan_api::job as api;
use resolve_path::PathResolveExt as _;
use tabwriter::TabWriter;

use crate::cli::{KeyValue, Output, color::*, yaml};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum ParameterTypeArg {
    Int,
    Float,
    Bool,
    Str,
}

impl From<ParameterTypeArg> for bauplan::project::ParameterType {
    fn from(t: ParameterTypeArg) -> Self {
        match t {
            ParameterTypeArg::Int => Self::Int,
            ParameterTypeArg::Float => Self::Float,
            ParameterTypeArg::Bool => Self::Bool,
            ParameterTypeArg::Str => Self::Str,
        }
    }
}

#[derive(Debug, clap::Args)]
pub(crate) struct ParameterArgs {
    #[command(subcommand)]
    pub command: ParameterCommand,
}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum ParameterCommand {
    /// List all parameters in a project
    #[clap(alias = "list")]
    Ls(ParameterLsArgs),
    /// Remove a parameter from a project
    #[clap(alias = "delete")]
    Rm(ParameterRmArgs),
    /// Set a parameter value in a project
    Set(ParameterSetArgs),
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # List parameters in current directory
  bauplan parameter ls

  # List parameters in specific project directory
  bauplan parameter ls --project-dir /path/to/project
"))]
pub(crate) struct ParameterLsArgs {
    /// Path to the root Bauplan project directory.
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Remove parameter from current project
  bauplan parameter rm db_connection

  # Remove parameter from specific project
  bauplan parameter rm api_key --project-dir /path/to/project
"))]
pub(crate) struct ParameterRmArgs {
    /// Name of the parameter to remove
    pub name: String,
    /// Path to the root Bauplan project directory.
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
}

#[derive(Debug, clap::Args)]
#[command(after_long_help = CliExamples("
  # Set string parameter
  bauplan parameter set env production --type str

  # Set integer parameter
  bauplan parameter set max_rows 1000 --type int

  # Set boolean parameter
  bauplan parameter set debug true --type bool

  # Set parameter from file
  bauplan parameter set config --type str --file config.json

  # Set parameter with description
  bauplan parameter set db_host localhost --type str --description \"Database host\"
"))]
pub(crate) struct ParameterSetArgs {
    /// Name
    pub name: String,
    /// A default value.
    pub default_value: Option<String>,
    /// The type of the parameter
    #[arg(long)]
    pub r#type: Option<ParameterTypeArg>,
    /// A description of the parameter
    #[arg(long)]
    pub description: Option<String>,
    /// Mark the parameter as required
    #[arg(long)]
    pub required: bool,
    /// Mark the parameter as optional
    #[arg(long)]
    pub optional: bool,
    /// Read value from file
    #[arg(short, long)]
    pub file: Option<PathBuf>,
    /// Path to the root Bauplan project directory.
    #[arg(short, long, default_value = ".")]
    pub project_dir: PathBuf,
}

pub(crate) fn handle(args: ParameterArgs, output: Output) -> anyhow::Result<()> {
    let project = match args.command {
        ParameterCommand::Ls(args) => list_parameters(args),
        ParameterCommand::Rm(args) => remove_parameter(args),
        ParameterCommand::Set(args) => set_parameter(args),
    }?;

    print_parameters(&project, output)
}

fn list_parameters(args: ParameterLsArgs) -> anyhow::Result<ProjectFile> {
    let project = load_project(&args.project_dir)?;
    for (name, param) in &project.parameters {
        param
            .eval_default()
            .with_context(|| format!("parameter {name:?}"))?;
    }
    check_finite_defaults(&project)?;
    Ok(project)
}

fn check_finite_defaults(project: &ProjectFile) -> anyhow::Result<()> {
    for (name, param) in &project.parameters {
        if let Some(f) = param.default.as_ref().and_then(serde_yaml::Value::as_f64)
            && !f.is_finite()
        {
            bail!("non-finite value for parameter {name:?}");
        }
    }
    Ok(())
}

fn remove_parameter(args: ParameterRmArgs) -> anyhow::Result<ProjectFile> {
    validate_parameter_name(&args.name)?;

    let mut project = load_project(&args.project_dir)?;

    if project.parameters.remove(&args.name).is_none() {
        bail!("parameter not found: {:?}", args.name);
    }

    save_parameter(&project, &args.name)?;
    Ok(project)
}

fn set_parameter(args: ParameterSetArgs) -> anyhow::Result<ProjectFile> {
    validate_parameter_name(&args.name)?;

    if args.default_value.is_some() && args.file.is_some() {
        anyhow::bail!("cannot set both value and file");
    }

    let default_value = if let Some(p) = &args.file {
        Some(std::fs::read_to_string(p)?)
    } else {
        args.default_value
    };

    let mut project = load_project(&args.project_dir)?;

    let param = project
        .parameters
        .entry(args.name.clone())
        .or_insert(ParameterDefault {
            param_type: ParameterType::default(),
            required: false,
            default: None,
            description: None,
        });

    if let Some(t) = args.r#type.map(ParameterType::from) {
        if t != param.param_type && param.default.is_some() && default_value.is_none() {
            bail!("cannot change the type of a parameter without also changing the default value");
        }

        param.param_type = t;
    }

    if let Some(v) = default_value {
        let value = parse_value(param.param_type, v)?;
        param.update_default(value)?;
    }

    if let Some(desc) = &args.description {
        let trimmed = desc.trim();
        param.description = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }

    if args.required {
        param.required = true;
    } else if args.optional {
        param.required = false;
    }

    save_parameter(&project, &args.name)?;
    Ok(project)
}

fn save_parameter(project: &ProjectFile, name: &str) -> anyhow::Result<()> {
    check_finite_defaults(project)?;
    yaml::edit(&project.path, |doc| {
        write_parameter(doc, name, project.parameters.get(name))
    })
    .context("unable to update parameter in project file")
}

fn write_parameter(
    doc: &mut nondestructive::yaml::Document,
    name: &str,
    param: Option<&ParameterDefault>,
) -> anyhow::Result<()> {
    let Some(ParameterDefault {
        param_type,
        required,
        default,
        description,
    }) = param
    else {
        let mut parameters = yaml::mapping_at_path(doc, &["parameters"])?;
        parameters.remove(name);

        // As in `init`, we omit the `parameters` section when it's empty.
        if parameters.as_ref().is_empty() {
            doc.as_mut().make_mapping().remove("parameters");
        }
        return Ok(());
    };

    let mut entry = yaml::mapping_at_path(doc, &["parameters", name])?;

    yaml::upsert_str(&mut entry, "type", &param_type.to_string());
    match default {
        None => {
            entry.remove("default");
        }
        Some(serde_yaml::Value::String(s)) => yaml::upsert_str(&mut entry, "default", s),
        Some(serde_yaml::Value::Bool(b)) => yaml::upsert_bool(&mut entry, "default", *b),
        Some(serde_yaml::Value::Number(n)) if n.is_i64() => {
            yaml::upsert_i64(&mut entry, "default", n.as_i64().unwrap())
        }
        Some(serde_yaml::Value::Number(n)) if n.is_f64() => {
            yaml::upsert_f64(&mut entry, "default", n.as_f64().unwrap())
        }
        v => bail!("invalid type for parameter default: {v:?}"),
    }

    if let Some(d) = &description {
        yaml::upsert_str(&mut entry, "description", d)
    } else {
        entry.remove("description");
    }

    if let Some(mut v) = entry.get_mut("required") {
        v.set_bool(*required);
    } else if *required {
        entry.insert_bool("required", true);
    }

    Ok(())
}

pub(super) fn load_project(dir: &Path) -> anyhow::Result<ProjectFile> {
    Ok(ProjectFile::from_dir(dir.try_resolve()?)?)
}

pub(super) fn resolve_parameters(
    project: &ProjectFile,
    args: Vec<KeyValue>,
) -> anyhow::Result<BTreeMap<String, api::ParameterValue>> {
    let mut parameters = BTreeMap::new();
    for KeyValue(name, value) in args {
        let Some(param) = project.parameters.get(&name) else {
            bail!("unknown parameter: {name:?}");
        };
        let value = parse_value(param.param_type, value)
            .with_context(|| format!("invalid parameter {name:?}"))?;
        let value = match value {
            ParameterValue::Str(s) => api::ParameterValue::String(s),
            ParameterValue::Int(i) => api::ParameterValue::Int(i),
            ParameterValue::Float(f) => api::ParameterValue::Float(f),
            ParameterValue::Bool(b) => api::ParameterValue::Bool(b),
        };
        parameters.insert(name, value);
    }
    Ok(parameters)
}

fn validate_parameter_name(name: &str) -> anyhow::Result<()> {
    if name.trim().is_empty() {
        bail!("empty parameter name");
    }

    if name.contains(|c: char| c.is_whitespace() || c == '.') {
        bail!("invalid parameter name: {name:?}")
    }

    Ok(())
}

fn parse_value(param_type: ParameterType, v: String) -> anyhow::Result<ParameterValue> {
    let ctx = || format!("invalid value {v:?} for {}", param_type);
    let value = match param_type {
        ParameterType::Int => v.parse().map(ParameterValue::Int).with_context(ctx)?,
        ParameterType::Float => v.parse().map(ParameterValue::Float).with_context(ctx)?,
        ParameterType::Bool => parse_bool(&v).map(ParameterValue::Bool).with_context(ctx)?,
        ParameterType::Str => ParameterValue::Str(v),
    };

    Ok(value)
}

fn parse_bool(s: &str) -> anyhow::Result<bool> {
    match s.to_lowercase().as_str() {
        "true" | "yes" | "1" | "on" => Ok(true),
        "false" | "no" | "0" | "off" => Ok(false),
        _ => Err(anyhow!("invalid boolean value: {s:?}")),
    }
}

fn print_parameters(project: &ProjectFile, output: Output) -> anyhow::Result<()> {
    if output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, &project.parameters)?;
        writeln!(out)?;
        return Ok(());
    }

    let mut tw = TabWriter::new(anstream::stdout().lock()).ansi(true);
    writeln!(&mut tw, "NAME\tTYPE\tREQUIRED\tDEFAULT\tDESCRIPTION")?;

    for (name, param) in &project.parameters {
        let (req_style, req_label) = if param.required {
            (BLUE, "required")
        } else {
            (DIM, "optional")
        };

        writeln!(
            &mut tw,
            "{BOLD}{name}{BOLD:#}\t{}\t{req_style}{req_label}{req_style:#}\t{}\t{DIM}{}{DIM:#}",
            param.param_type,
            param.display_default(),
            param.description.as_deref().unwrap_or("-"),
        )?;
    }

    tw.flush()?;
    Ok(())
}
