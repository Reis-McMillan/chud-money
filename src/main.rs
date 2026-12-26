//! chud-money: axum backend for a Kalshi trading dashboard.
//!
//! Stores tracked markets in MongoDB, streams each market's CF Benchmarks
//! index, Kalshi ticker, trades and orderbooks (plus the Coinbase ticker,
//! trades and level2 book of the spot product and perpetual future the market
//! names, if any, and the public book ticker, depth and trades of its Binance
//! spot symbol) over per-market feed tasks,
//! writes them to QuestDB, and exposes REST + websocket proxy endpoints.
//!
//! Configuration is read from the environment (see `.env.example`).

mod archive;
mod binance;
mod coinbase;
mod config;
mod controllers;
mod db;
mod error;
mod feeds;
mod kalshi;
mod middleware;
mod model;
mod state;

use std::sync::Arc;

use anyhow::{Context, Result};
use tracing_subscriber::EnvFilter;
use verys_rs_client::{Config as VerysConfig, VerysClient};

use crate::coinbase::auth::Auth as CoinbaseAuth;
use crate::config::Config;
use crate::db::mongo::Mongo;
use crate::db::questdb::Questdb;
use crate::kalshi::auth::Auth;
use crate::kalshi::client::KalshiClient;
use crate::model::Model;
use crate::model::market::Market;
use crate::state::AppState;

#[tokio::main]
async fn main() -> Result<()> {
    // See the `rustls` entry in Cargo.toml: two crypto backends are linked, so
    // one must be selected before the first TLS handshake (Kalshi, Verys,
    // MongoDB) or that task panics. aws-lc-rs is what jsonwebtoken uses.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("a rustls crypto provider was already installed"))?;

    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let config = Config::from_env()?;

    let pem = std::fs::read_to_string(&config.kalshi_key_path)
        .with_context(|| format!("reading private key at {}", config.kalshi_key_path))?;
    let auth = Auth::new(config.kalshi_key_id.clone(), &pem)?;
    let kalshi = Arc::new(KalshiClient::new(config.kalshi_env.endpoints(), auth));
    tracing::info!(env = config.kalshi_env.as_str(), key = kalshi.key_id(), "kalshi client ready");
    let coinbase_auth = match &config.cdp_key {
        Some((key_id, secret)) => {
            let auth = CoinbaseAuth::new(key_id.clone(), secret).context("CDP_API_KEY_SECRET")?;
            tracing::info!(key = %auth.key_id, "coinbase websocket auth ready");
            Some(Arc::new(auth))
        }
        None => {
            tracing::info!("no CDP api key configured; coinbase websockets will subscribe unauthenticated");
            None
        }
    };
    // JWKS only: the SPA runs the login, so no callback host, secret or scopes.
    let verys_client = Arc::new(VerysClient::new(VerysConfig::new(
        "",
        config.auth_url.clone(),
        config.client_id.clone(),
        None,
        Vec::<String>::new(),
    )));
    tracing::info!(
        auth_url = %config.auth_url,
        issuer = %config.verys_issuer,
        audience = %config.client_id,
        "verys client ready"
    );

    let mongo = Mongo::connect(&config.mongo_uri, &config.mongo_db).await?;
    mongo.ensure_indexes(&[Market::spec()]).await?;

    let questdb = Questdb::connect(&config.questdb_ilp_conf, config.questdb_pg_conninfo.clone()).await?;
    // Not fatal: a bad GCS setup must not take ingestion down with it.
    match &config.archive {
        Some(archive) => {
            if let Err(e) = archive::spawn(questdb.clone(), archive.clone()) {
                tracing::error!(error = format!("{e:#}"), "questdb archive disabled: setup failed");
            }
        }
        None => tracing::info!("GCS_BUCKET not set; questdb archive disabled"),
    }

    let state = AppState {
        config: Arc::new(config),
        mongo,
        questdb,
        kalshi,
        coinbase_auth,
        feeds: Default::default(),
        verys_client,
        data_streams: controllers::data::StreamLimits::new(
            controllers::data::USER_STREAMS,
            controllers::data::DATA_STREAMS,
        ),
    };

    let markets = Market::all(&state.mongo).await?;
    for market in markets {
        tracing::info!(tag = %market.tag, series = %market.series_ticker, "starting feed");
        state.feeds.spawn(&state, market).await;
    }

    let bind = state.config.bind_addr.clone();
    let listener = tokio::net::TcpListener::bind(&bind).await.with_context(|| format!("binding {bind}"))?;
    tracing::info!(%bind, "listening");
    axum::serve(listener, controllers::router(state)).with_graceful_shutdown(shutdown_signal()).await?;
    Ok(())
}

/// Resolves on SIGINT (ctrl-c) or SIGTERM. Kubernetes sends SIGTERM when a
/// pod is replaced; without handling it the process would sit out the grace
/// period and then be SIGKILLed mid-flush.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::warn!(%err, "cannot listen for SIGTERM; only ctrl-c will stop the server");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::info!("shutting down");
}
