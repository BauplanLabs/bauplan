use std::io::{BufRead, BufReader, Write, stdout};

use anyhow::Context as _;
use bauplan::diagnostic::{task_description, write_task_failure};
use bauplan_api::job::{Task, TaskKind, TaskStatus};
use chrono::Local;
use serde::ser::{SerializeSeq as _, Serializer as _};
use tabwriter::TabWriter;

use super::JobLogsArgs;
use crate::cli::{
    Cli, Output, api_error,
    color::{GREEN, YELLOW, format_datetime},
};

pub(super) fn sort_by_start_time(tasks: &mut [Task]) {
    tasks.sort_by_key(|task| (task.started_at.is_none(), task.started_at));
}

pub(super) fn print_tasks(tasks: &[Task], utc: bool) -> anyhow::Result<()> {
    const DESCRIPTION_WIDTH: usize = 48;

    let mut tw = TabWriter::new(anstream::stdout().lock()).ansi(true);
    writeln!(tw, "\nID\tKIND\tSTATUS\tSTARTED\tDURATION\tDESCRIPTION")?;
    for task in tasks {
        let started = match task.started_at {
            Some(dt) if utc => dt.format("%H:%M:%S").to_string(),
            Some(dt) => dt.with_timezone(&Local).format("%H:%M:%S").to_string(),
            None => "-".to_owned(),
        };
        let mut description = task_description(task);
        if description.chars().count() > DESCRIPTION_WIDTH {
            description = description.chars().take(DESCRIPTION_WIDTH - 3).collect();
            description.push_str("...");
        }
        writeln!(
            tw,
            "{}\t{}\t{}\t{}\t{}\t{}",
            task.id,
            kind(&task.kind),
            status(&task.status),
            started,
            duration(task),
            description
        )?;
    }

    tw.flush()?;
    Ok(())
}

pub(super) fn print_task(task: &Task, output: Output, utc: bool) -> anyhow::Result<()> {
    if output == Output::Json {
        let mut out = stdout().lock();
        serde_json::to_writer(&mut out, task)?;
        writeln!(out)?;
        return Ok(());
    }

    let mut tw = TabWriter::new(anstream::stdout().lock()).ansi(true);
    writeln!(tw, "{GREEN}Task ID{GREEN:#}\t{}", task.id)?;
    writeln!(tw, "{GREEN}Kind{GREEN:#}\t{}", kind(&task.kind))?;
    writeln!(
        tw,
        "{GREEN}Description{GREEN:#}\t{}",
        task_description(task)
    )?;
    writeln!(tw, "{GREEN}Status{GREEN:#}\t{}", status(&task.status))?;
    if let TaskStatus::Failed(failure) = &task.status {
        write_task_failure(&mut tw, failure, GREEN)?;
    }
    if let Some(code) = task.exit_code {
        writeln!(tw, "{GREEN}Exit code{GREEN:#}\t{code}")?;
    }
    writeln!(tw, "{GREEN}Inputs{GREEN:#}\t{}", task.inputs.len())?;
    writeln!(tw, "{GREEN}Outputs{GREEN:#}\t{}", task.outputs.len())?;
    for (label, time) in [
        ("Created at", Some(task.created_at)),
        ("Scheduled at", task.scheduled_at),
        ("Started at", task.started_at),
        ("Finished at", task.finished_at),
    ] {
        writeln!(
            tw,
            "{GREEN}{label}{GREEN:#}\t{}",
            format_datetime(time, utc, false)
        )?;
    }
    writeln!(tw, "{GREEN}Duration{GREEN:#}\t{}", duration(task))?;
    if let Some(ms) = task.stats.cpu_time_ms {
        writeln!(tw, "{GREEN}CPU time{GREEN:#}\t{ms}ms")?;
    }
    for (label, bytes) in [
        ("Peak memory", task.stats.memory_peak_bytes),
        ("Avg memory", task.stats.memory_avg_bytes),
    ] {
        if let Some(bytes) = bytes {
            writeln!(
                tw,
                "{GREEN}{label}{GREEN:#}\t{:.2} MiB",
                bytes as f64 / (1024.0 * 1024.0)
            )?;
        }
    }

    tw.flush()?;
    Ok(())
}

fn duration(task: &Task) -> String {
    match (task.started_at, task.finished_at) {
        (Some(start), Some(end)) => format!("{:.2}s", (end - start).as_seconds_f64()),
        _ => "-".to_owned(),
    }
}

fn kind(kind: &TaskKind) -> &'static str {
    match kind {
        TaskKind::Sql => "sql",
        TaskKind::PythonModel => "python_model",
        TaskKind::PythonExpectation => "python_expectation",
        TaskKind::TableWrite => "table_write",
        TaskKind::Unknown(_) => "unknown",
    }
}

fn status(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "pending",
        TaskStatus::Running => "running",
        TaskStatus::Completed => "completed",
        TaskStatus::Failed(_) => "failed",
        TaskStatus::Cached => "cached",
        TaskStatus::Cancelled => "cancelled",
        TaskStatus::Unknown(_) => "unknown",
    }
}

#[derive(serde::Serialize)]
struct LogLine<'a> {
    task_id: &'a str,
    stream: &'a str,
    message: &'a str,
}

pub(super) fn logs(cli: &Cli, args: JobLogsArgs) -> anyhow::Result<()> {
    let task_ids = match &args.task_id {
        Some(id) => vec![id.clone()],
        None => {
            let mut job = cli.jobs().get_job(args.job_id.clone()).map_err(api_error)?;
            sort_by_start_time(&mut job.tasks);
            job.tasks.into_iter().map(|task| task.id).collect()
        }
    };

    let mut out = stdout().lock();
    let incomplete = match cli.global.output {
        Output::Json => {
            let mut serializer = serde_json::Serializer::new(&mut out);
            let mut seq = serializer.serialize_seq(None)?;
            let incomplete = read_logs(cli, &args, &task_ids, |line| {
                seq.serialize_element(&line)?;
                Ok(())
            })?;
            seq.end()?;
            writeln!(out)?;
            incomplete
        }
        Output::Tty => read_logs(cli, &args, &task_ids, |line| {
            if args.all {
                write!(out, "[{}] ", line.task_id)?;
            }
            writeln!(out, "[{}] {}", line.stream, line.message)?;
            Ok(())
        })?,
    };

    if incomplete {
        anyhow::bail!("incomplete logs for job {}", args.job_id);
    }

    Ok(())
}

fn read_logs(
    cli: &Cli,
    args: &JobLogsArgs,
    task_ids: &[String],
    mut emit: impl FnMut(LogLine<'_>) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let client = cli.jobs();
    let mut incomplete = false;
    for task_id in task_ids {
        // TODO: In --all, skip tasks that produce no logs once the API reports that explicitly.
        let logs = client
            .get_task_logs((args.job_id.clone(), task_id.clone()))
            .map_err(api_error)
            .with_context(|| format!("failed to get logs for task {task_id}"))?;

        for (stream, log) in [("stdout", logs.stdout), ("stderr", logs.stderr)] {
            let mut failed = |err: anyhow::Error| {
                let err = err.context(format!("failed to download {stream} for task {task_id}"));
                if !args.all {
                    return Err(err);
                }

                incomplete = true;
                anstream::eprintln!("{YELLOW}WARNING:{YELLOW:#} {err:#}");
                Ok(())
            };

            let mut body = match bauplan::job::download_presigned(&cli.agent, &log.url) {
                Ok(body) => body,
                Err(err) => {
                    failed(err.into())?;
                    continue;
                }
            };
            for line in BufReader::new(body.as_reader()).split(b'\n') {
                let line = match line {
                    Ok(line) => line,
                    Err(err) => {
                        failed(err.into())?;
                        break;
                    }
                };
                let line = line.strip_suffix(b"\r").unwrap_or(&line);
                emit(LogLine {
                    task_id,
                    stream,
                    message: &String::from_utf8_lossy(line),
                })?;
            }
        }
    }

    Ok(incomplete)
}
