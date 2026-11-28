#[tokio::main]
async fn main() {
    std::process::exit(unofficial_pecron_api_rs::cli::run().await);
}
