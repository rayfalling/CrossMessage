use std::io::Write;

use clap::Parser;

fn main() {
    let cli = cmctl::cli::Cli::parse();
    let stdout = std::io::stdout();
    let stderr = std::io::stderr();
    let mut out = stdout.lock();
    let mut err = stderr.lock();

    if let Err(error) = cmctl::run(cli, &mut out) {
        let _ = writeln!(err, "cmctl: {error:#}");
        std::process::exit(1);
    }
}
