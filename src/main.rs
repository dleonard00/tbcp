mod bench;
mod cli;
mod control;
mod discover;
mod doctor;
mod io_engine;
mod planner;
mod protocol;
mod rdma;
mod session;
mod tcp_fallback;
mod transfer;
mod ui;

#[cfg(test)]
mod tests;

use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};

use crate::cli::{Command, ServeArgs, parse_cli};
use crate::control::ControlChannel;
use crate::planner::expand_tilde;
use crate::session::run_server_session;

fn main() {
    let cancel = Arc::new(AtomicBool::new(false));
    {
        let c = Arc::clone(&cancel);
        let _ = ctrlc::set_handler(move || {
            if c.swap(true, Ordering::SeqCst) {
                std::process::exit(130);
            }
            eprintln!("\nCancelling transfer and cleaning up RDMA resources...");
        });
    }

    if let Err(e) = run(&cancel) {
        eprintln!("tbcp error: {e:#}");
        std::process::exit(1);
    }
}

fn run(cancel: &AtomicBool) -> Result<()> {
    let cli = parse_cli();
    match cli.command {
        Command::Cp(args) => session::run_copy(&args, cancel),
        Command::Doctor(args) => doctor::run_doctor(&args),
        Command::Bench(args) => bench::run_bench(&args, cancel),
        Command::Devices(args) => doctor::run_devices(&args),
        Command::Serve(args) => run_serve(&args, cancel),
    }
}

fn run_serve(args: &ServeArgs, cancel: &AtomicBool) -> Result<()> {
    let base_dir: Option<PathBuf> = args.dir.as_deref().map(expand_tilde);
    if args.stdio {
        let ch = ControlChannel::from_stdio_server()?;
        return run_server_session(ch, base_dir.as_deref(), args.fsync, args.verbose, cancel);
    }

    let listener = TcpListener::bind(&args.listen)
        .with_context(|| format!("failed to bind tbcp server on {}", args.listen))?;
    eprintln!(
        "tbcp serving on {}{}",
        args.listen,
        base_dir
            .as_ref()
            .map(|p| format!(" (base dir: {})", p.display()))
            .unwrap_or_default()
    );

    loop {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (ch, peer) = ControlChannel::accept_tcp(&listener)?;
        if args.verbose {
            eprintln!("[serve] accepted connection from {peer}");
        }
        if let Err(e) = run_server_session(ch, base_dir.as_deref(), args.fsync, args.verbose, cancel)
        {
            eprintln!("[serve] session from {peer} failed: {e:#}");
        }
        if args.once {
            return Ok(());
        }
    }
}
