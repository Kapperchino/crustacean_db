use std::{fs, net::SocketAddr, path::PathBuf};

use anyhow::Result;
use clap::Parser;
use crustacean_server::service::serve;
use tokio::net::TcpListener;

#[derive(Parser)]
struct Options {
    #[arg(long, default_value = "127.0.0.1:4500")]
    listen: SocketAddr,
    #[arg(long, default_value = "data")]
    data: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    fs::create_dir_all(&options.data)?;
    let listener = TcpListener::bind(options.listen).await?;
    println!("listening on {}", listener.local_addr()?);
    serve(listener, options.data.join("log")).await
}
