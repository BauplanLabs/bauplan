use std::io::{Write as _, stdout};

use tabwriter::TabWriter;

use crate::cli::{Cli, Output, api_error, color::GREEN};

pub(crate) fn handle(cli: &Cli) -> anyhow::Result<()> {
    let identity = cli
        .caller_identity()
        .get_caller_identity()
        .map_err(api_error)?;

    match cli.global.output {
        Output::Json => {
            let mut out = stdout().lock();
            serde_json::to_writer(&mut out, &identity)?;
            writeln!(out)?;
        }
        Output::Tty => {
            let mut tw = TabWriter::new(anstream::stdout().lock()).ansi(true);
            writeln!(&mut tw, "{GREEN}Username{GREEN:#}\t{}", identity.username)?;
            tw.flush()?;
        }
    }

    Ok(())
}
