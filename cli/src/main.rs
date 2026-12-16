mod action;
mod args;
mod client;
mod display;
mod monitor;

use args::{Cli, Command};
use clap::{Parser, error::ErrorKind};
use client::{Api, Result};
use serde_json::{Value, json};
use std::{
    io::{self, IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};

fn run(cli: Cli) -> Result<()> {
    let api = Api::new(&cli.broker, cli.dry_run)?;
    let mut stdout = io::stdout().lock();
    let watch = matches!(cli.command, Command::Monitor { once: false, .. });
    let redraw = watch
        && stdout.is_terminal()
        && !cli.json
        && std::env::var("TERM").as_deref() != Ok("dumb");
    loop {
        let value = api.execute(&cli.command)?;
        let text = if cli.json {
            value.to_string()
        } else if cli.dry_run {
            format!("{value:#}")
        } else {
            display::render(&cli.command, &value)
        };
        let prefix = if redraw { "\x1b[2J\x1b[H" } else { "" };
        if let Err(e) = writeln!(stdout, "{prefix}{text}").and_then(|_| stdout.flush()) {
            if e.kind() == io::ErrorKind::BrokenPipe {
                return Ok(());
            }
            return Err(json!({"code":"output","error":"Cannot write to stdout"}));
        }
        match cli.command {
            Command::Monitor {
                once: false,
                interval,
                ..
            } => std::thread::sleep(Duration::from_secs(interval)),
            _ => return Ok(()),
        }
    }
}

fn fail(error: Value, machine: bool) -> ExitCode {
    if machine {
        let _ = writeln!(io::stdout(), "{error}");
    } else {
        eprintln!(
            "{}: {}",
            error["code"].as_str().unwrap_or("error"),
            error["error"].as_str().unwrap_or_default().escape_debug()
        );
    }
    if error["code"] == "invalid_argument" && error.get("http_status").is_none() {
        ExitCode::from(2)
    } else {
        ExitCode::FAILURE
    }
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err)
            if !matches!(
                err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) && std::env::args_os().any(|a| a == "--json") =>
        {
            return fail(
                client::invalid("Invalid arguments. See spooltailctl COMMAND --help"),
                true,
            );
        }
        Err(err) => err.exit(),
    };
    let machine = cli.json;
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => fail(err, machine),
    }
}
