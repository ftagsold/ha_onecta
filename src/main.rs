//! ha-onecta: bridge the Daikin Onecta cloud API (app client) to Home Assistant
//! over MQTT discovery.
//!
//! Tasks:
//!   * MQTT event loop — only drives the connection and forwards events, so it
//!     never blocks and the client request queue is always drained.
//!   * connect handler — on every ConnAck: announce online, subscribe, resync.
//!   * command handler — HA command messages -> Onecta PATCH.
//!   * WebSocket push ([`ws`]) — real-time state updates.
//!   * statistics importer ([`ha_stats`]) — energy history -> HA long-term stats.
//!   * main loop — periodic REST reconcile poll.
//!
//! Resilience: every dependency may be down at startup or vanish later. MQTT,
//! the Onecta WebSocket, Home Assistant (statistics) and the IdP each
//! reconnect on their own with backoff ([`retry::Backoff`]); nothing needs a
//! restart. HA's birth message (`homeassistant/status` = `online`) triggers a
//! full republish. Should a task die anyway (a bug), the process exits
//! non-zero so the container restart policy brings it back clean.

mod api;
mod auth;
mod browser;
mod config;
mod ha;
mod ha_stats;
mod meters;
mod model;
mod retry;
mod stats_plan;
mod ws;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use tokio::sync::{mpsc, Mutex, Notify};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::api::ApiClient;
use crate::auth::Authenticator;
use crate::config::Settings;
use crate::ha::HaBridge;
use crate::retry::Backoff;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let settings = Settings::from_env().context("loading configuration")?;
    info!(
        api = %settings.daikin.api_base,
        auth_mode = ?settings.auth_mode,
        poll_s = settings.poll_interval.as_secs(),
        "starting ha-onecta"
    );

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .user_agent("ha-onecta")
        .build()
        .context("building HTTP client")?;

    let auth = Arc::new(Mutex::new(
        Authenticator::new(&settings, http.clone())
            .await
            .context("initialising authenticator")?,
    ));
    let api = ApiClient::new(http, settings.daikin.api_base.clone(), auth.clone());

    // MQTT connection with a Last-Will so HA shows entities unavailable if we die.
    let mut mqtt_opts = MqttOptions::new(
        &settings.mqtt.client_id,
        &settings.mqtt.host,
        settings.mqtt.port,
    );
    mqtt_opts.set_keep_alive(Duration::from_secs(30));
    mqtt_opts.set_last_will(HaBridge::last_will(&settings.mqtt));
    if let (Some(u), Some(p)) = (&settings.mqtt.username, &settings.mqtt.password) {
        mqtt_opts.set_credentials(u, p);
    }
    let (mqtt_client, mut eventloop) = AsyncClient::new(mqtt_opts, 1024);

    // Energy meters need HA access: their value includes the history in HA.
    let meters_enabled = settings.ha_url.is_some() && settings.ha_token.is_some();
    let bridge = Arc::new(Mutex::new(HaBridge::new(
        mqtt_client.clone(),
        settings.mqtt.clone(),
        api.clone(),
        meters_enabled,
    )));

    let connected = Arc::new(Notify::new());
    let resync = Arc::new(Notify::new());
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<rumqttc::Publish>();
    // Long-running tasks. None of them ends on its own: if one does (panic),
    // the process exits so the container restarts it in a clean state.
    let mut tasks: JoinSet<&'static str> = JoinSet::new();
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    // MQTT event loop. Must never wait on the bridge lock: while it is not
    // polling, nobody drains the client's request queue, and a sync holding
    // the lock would block forever once that queue is full. Polling again
    // after an error reconnects; the broker may be down for any length of time.
    {
        let connected = connected.clone();
        let ha_status = ha::ha_status_topic(&settings.mqtt);
        tasks.spawn(async move {
            let mut backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(30));
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        info!("connected to MQTT broker");
                        backoff.reset();
                        connected.notify_one();
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) if p.topic == ha_status => {
                        // A retained copy arrives with every subscribe; only a
                        // live birth message means HA has just (re)started.
                        if !p.retain && p.payload.as_ref() == b"online" {
                            info!("Home Assistant came online; republishing everything");
                            connected.notify_one();
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        let _ = cmd_tx.send(p);
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let delay = backoff.next_delay();
                        warn!(
                            error = %e,
                            retry_in_ms = delay.as_millis() as u64,
                            "MQTT connection error; reconnecting"
                        );
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        });
    }

    // On every (re)connect: announce online + subscribe, then resync state.
    {
        let bridge = bridge.clone();
        let resync = resync.clone();
        tasks.spawn(async move {
            loop {
                connected.notified().await;
                if let Err(e) = bridge.lock().await.announce_online().await {
                    warn!(error = %e, "failed to announce online");
                }
                resync.notify_one();
            }
        });
    }

    // HA commands -> Onecta PATCH, in arrival order.
    {
        let bridge = bridge.clone();
        tasks.spawn(async move {
            while let Some(p) = cmd_rx.recv().await {
                if let Err(e) = HaBridge::handle_command(&bridge, &p.topic, &p.payload).await {
                    warn!(topic = %p.topic, error = %format!("{e:#}"), "command failed");
                }
            }
            "command handler"
        });
    }

    // Authenticate with backoff. MQTT is already up, so failures are surfaced
    // in Home Assistant (bridge "problem" sensor) instead of crash-looping. A
    // refresh token written by a separate interactive bootstrap (sharing the
    // /data volume) is picked up on the next attempt.
    let mut backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(600));
    loop {
        let attempt = async {
            let mut a = auth.lock().await;
            a.reload_tokens();
            a.bootstrap().await
        };
        let result = tokio::select! {
            r = attempt => r,
            _ = &mut shutdown => return Ok(()),
            Some(t) = tasks.join_next() => return Err(task_died(t)),
        };
        match result {
            Ok(()) => {
                info!("authenticated");
                let _ = bridge.lock().await.set_problem(false, "ok").await;
                break;
            }
            Err(e) => {
                let delay = backoff.next_delay();
                error!(
                    error = %format!("{e:#}"),
                    retry_in_s = delay.as_secs(),
                    "authentication failed; retrying"
                );
                let _ = bridge
                    .lock()
                    .await
                    .set_problem(true, &format!("auth: {e:#}"))
                    .await;
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = &mut shutdown => return Ok(()),
                    Some(t) = tasks.join_next() => return Err(task_died(t)),
                }
            }
        }
    }

    // Energy data -> statistics importer: every WebSocket push, plus every
    // reconcile poll (the first one is the startup import).
    let (stats_tx, stats_rx) = mpsc::channel(256);
    {
        let ws = ws::run(
            settings.daikin.ws_base.clone(),
            auth.clone(),
            bridge.clone(),
            stats_tx.clone(),
        );
        tasks.spawn(async move {
            ws.await;
            "Onecta websocket"
        });
    }
    {
        let stats = ha_stats::run(settings.clone(), mqtt_client.clone(), stats_rx);
        tasks.spawn(async move {
            stats.await;
            "statistics importer"
        });
    }

    // Main loop: periodic reconcile poll + immediate resync on (re)connect.
    let mut interval = tokio::time::interval(settings.poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => sync_once(&api, &bridge, &stats_tx).await,
            _ = resync.notified() => sync_once(&api, &bridge, &stats_tx).await,
            _ = &mut shutdown => break,
            Some(t) = tasks.join_next() => return Err(task_died(t)),
        }
    }

    info!("shutting down");
    // Mark offline explicitly: a clean disconnect does not trigger the LWT.
    let _ = mqtt_client
        .publish(
            format!("{}/bridge/availability", settings.mqtt.base_topic),
            QoS::AtLeastOnce,
            true,
            "offline",
        )
        .await;
    let _ = mqtt_client.disconnect().await;
    // Give the event loop a moment to flush both requests.
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(())
}

/// Error for a long-running task that ended: it never should.
fn task_died(result: Result<&'static str, tokio::task::JoinError>) -> anyhow::Error {
    match result {
        Ok(name) => anyhow::anyhow!("{name} task ended unexpectedly; exiting for a clean restart"),
        Err(e) => anyhow::anyhow!("task failed: {e}; exiting for a clean restart"),
    }
}

/// Resolves on Ctrl-C or SIGTERM (`podman stop` / `docker stop`).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Fetch all devices, push state + discovery to HA, and hand the energy data to
/// the statistics importer. Reflects failures on the bridge "problem" sensor so
/// a broken login is visible in Home Assistant.
async fn sync_once(
    api: &ApiClient,
    bridge: &Arc<Mutex<HaBridge>>,
    stats_tx: &mpsc::Sender<ha_stats::EnergyUpdate>,
) {
    match api.get_devices().await {
        Ok(json) => {
            for update in ha_stats::energy_updates(&json) {
                // Never block the poll; a dropped update is resent next poll.
                let _ = stats_tx.try_send(update);
            }
            let devices = model::parse_devices(&json);
            info!(devices = devices.len(), "synced from Onecta");
            let mut b = bridge.lock().await;
            match b.sync(&devices).await {
                Ok(()) => {
                    let _ = b.set_problem(false, "ok").await;
                }
                Err(e) => {
                    error!(error = %e, "publishing to MQTT failed");
                    let _ = b.set_problem(true, &format!("mqtt: {e}")).await;
                }
            }
        }
        Err(e) => {
            error!(error = %format!("{e:#}"), "failed to fetch devices");
            let _ = bridge
                .lock()
                .await
                .set_problem(true, &format!("{e:#}"))
                .await;
        }
    }
}
