//! Service-independent host for the existing browser harness; uses production routes.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8081").await?;
    axum::serve(listener, turmeric_ingest::handler::asset_router::<()>()).await?;
    Ok(())
}
