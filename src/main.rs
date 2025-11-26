// src/main.rs
#![allow(unused)]
use std::path::PathBuf;
use iroh::{
    protocol::Router,
    Endpoint
};
use iroh_blobs::{
    store::mem::MemStore,
    ticket::BlobTicket,
    BlobsProtocol
};
use clap::Parser;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// type of action either send or receive
    #[command(subcommand)]
    action: Action,
}

#[derive(clap::Subcommand, Debug)]
enum Action {
    Send {
        /// File to send
        #[arg(short, long, value_name = "FILE")]
        file: PathBuf,
    },
    Receive {
        /// Blob ticket to receive
        #[arg(short, long, value_name = "TICKET")]
        ticket: BlobTicket,
        /// Optional output path (defaults to CWD)
        #[arg(short, long, value_name = "OUT")]
        out: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Create an endpoint, it allows creating and accepting
    // connections in the iroh p2p world
    let endpoint = Endpoint::bind().await?;

    // We initialize an in-memory backing store for iroh-blobs
    let store = MemStore::new();

    // Then we initialize a struct that can accept blobs requests over iroh connections
    let blobs = BlobsProtocol::new( &store, None);

    let args = Args::parse();
    
    match args.action {
        Action::Send { file} => {
            println!("Sending file: {:?}", file);
            let abs_path = std::path::absolute(&file)?;
            println!("Hashing file...");
            // When we import a blob, we get back a "tag" that refers to said blob in the store
            // and allows us to control when/if it gets garbage-collected
            let tag = store.blobs().add_path(abs_path).await?;

            let node_id = endpoint.id();
            let ticket = BlobTicket::new(node_id.into(), tag.hash, tag.format);
            println!("File hashed. Fetch this file by running:");
            println!("  cargo run --example blobs -- receive -t {}", ticket.to_string());

            // For sending files we build a router that accepts blobs connections & routes them
            // to the blobs protocol.
            let router = Router::builder(endpoint)
                .accept(iroh_blobs::ALPN, blobs)
                .spawn();
            tokio::signal::ctrl_c().await?;

            // Gracefully shut down the router on Ctrl-C
            println!("Shutting down...");
            router.shutdown().await;
        }
        Action::Receive { ticket, out } => {
            let abs_path = std::path::absolute(&out.unwrap())?;
            println!("Receiving ticket: {:?} to {:?}", ticket, &abs_path);
            let downloader = store.downloader(&endpoint);
            println!("Starting download...");
            downloader
                .download(ticket.hash(), Some(ticket.addr().id))
                .await?;
            println!("Download complete.");
            println!("Saving to disk...");
            store.blobs().export(ticket.hash(), abs_path).await?;
            println!("File saved.");
            println!("Closing endpoint...");
            endpoint.close().await;

                
        }
    }
    Ok(())
    
}
