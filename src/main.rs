mod cli;
mod client;
mod protocol;
mod server;
mod session;
mod transfer;
mod transport;

fn main() {
    if let Err(error) = cli::run() {
        eprintln!("Error: {error}");
        std::process::exit(2);
    }
}
