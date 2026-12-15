use emcp::{AppBuilder, AppIdentity, Marketplace, Visibility};

fn main() -> std::process::ExitCode {
    let mut market = Marketplace::from_directory("plugins");
    if std::env::var_os("MARKET_PRIVATE").is_some() {
        market = market.visibility(Visibility::Authenticated);
    }
    if let Ok(scope) = std::env::var("MARKET_PUBLISH_SCOPE") {
        market = market.publish_scope(scope);
    }
    let app = AppBuilder::new(AppIdentity {
        name: "plugin-market",
        version: "1",
        env_prefix: "MARKET",
        config_file: "market.yaml",
        data_dir: "./data",
    })
    .marketplace(market)
    .build()
    .unwrap();
    emcp::run(app)
}
