//! Formatting for planner diagnostics and failed tasks.

use std::io::Write;

use anstyle::Style;
use bauplan_api::diagnostic::{Diagnostic, Severity};
use bauplan_api::job::{JobDetails, JobFailure, JobWithTasks, Task, TaskFailure, TaskStatus};
use tabwriter::TabWriter;

pub(crate) fn failure_message(job: &JobWithTasks, reason: &JobFailure) -> String {
    let id = &job.job.id;
    let kind = match job.job.details {
        JobDetails::Query(_) => "query",
        JobDetails::Run(_) => "run",
        JobDetails::Unknown(_) => "job",
    };
    let mut message = match reason {
        JobFailure::Internal => format!("{kind} {id} failed due to an internal error"),
        JobFailure::Planning => format!("{kind} {id} failed during planning"),
        JobFailure::MergeConflict => format!("{kind} {id} failed due to a merge conflict"),
        JobFailure::BranchHeadChanged => {
            format!("{kind} {id} failed because the branch head changed")
        }
        JobFailure::Task { task_id } if job.tasks.is_empty() => {
            format!("{kind} {id} failed at task {task_id}")
        }
        JobFailure::Task { .. } | JobFailure::Unknown(_) => format!("{kind} {id} failed"),
    };

    let mut out = TabWriter::new(Vec::new());
    if write_job_diagnostics(&mut out, job, Style::new()).is_ok()
        && let Ok(details) = out.into_inner()
    {
        message.push_str(String::from_utf8_lossy(&details).trim_end());
    }

    message
}

/// Format a task description for a single row of tabular output.
pub fn task_description(task: &Task) -> String {
    task.description.replace(['\n', '\r', '\t'], " ")
}

/// Write the planner diagnostics followed by each failed task.
pub fn write_job_diagnostics(
    out: &mut impl Write,
    job: &JobWithTasks,
    style: Style,
) -> std::io::Result<()> {
    for diagnostic in &job.job.diagnostics {
        writeln!(out)?;
        write_diagnostic(out, diagnostic, style)?;
    }

    for task in &job.tasks {
        let TaskStatus::Failed(failure) = &task.status else {
            continue;
        };
        writeln!(out, "\n{style}Task ID{style:#}\t{}", task.id)?;
        if !task.description.trim().is_empty() {
            writeln!(
                out,
                "{style}Description{style:#}\t{}",
                task_description(task)
            )?;
        }
        write_task_failure(out, failure, style)?;
    }
    Ok(())
}

/// Write the reason a task failed, including any diagnostic from user code.
pub fn write_task_failure(
    out: &mut impl Write,
    failure: &TaskFailure,
    style: Style,
) -> std::io::Result<()> {
    let message = match failure {
        TaskFailure::User { error } => return write_diagnostic(out, error, style),
        TaskFailure::ExpectationFailed => "Expectation failed",
        TaskFailure::Internal => "Internal error",
        TaskFailure::Unknown(_) => "Unknown failure",
    };
    writeln!(out, "{style}Error{style:#}\t{message}")
}

/// Write a diagnostic with its source locations and suggested fix, if available.
pub fn write_diagnostic(
    out: &mut impl Write,
    diagnostic: &Diagnostic,
    style: Style,
) -> std::io::Result<()> {
    let severity = match diagnostic.kind {
        Severity::Error => "Error",
        Severity::Warning => "Warning",
        Severity::Tip => "Tip",
    };
    writeln!(out, "{style}{severity}{style:#}\t{}", diagnostic.message)?;
    for source in &diagnostic.source {
        if source.filepath.as_os_str().is_empty() {
            continue;
        }
        write!(out, "{style}Source{style:#}\t{}", source.filepath.display())?;
        if !source.label.is_empty() {
            write!(out, " ({})", source.label)?;
        }
        writeln!(out)?;
    }
    if let Some(help) = &diagnostic.help {
        writeln!(out, "{style}Help{style:#}\t{help}")?;
    }
    Ok(())
}
