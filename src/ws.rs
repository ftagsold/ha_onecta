//! Real-time push via the Onecta WebSocket (`wss://wsapi.onecta.daikineurope.com`).
//!
//! The app opens this socket with an `Authorization: Bearer <access_token>`
//! header and the server pushes one JSON message per characteristic change:
//!
//! ```json
//! {"event":"gateway:managementpoint:characteristic","eventType":"update",
//!  "embeddedId":"climateControl","gatewayDeviceId":"<id>",
//!  "data":{"name":"onOffMode","value":"on", ...}}
//! ```
//!
//! Each message carries the full characteristic, so we apply it straight to the
//! affected MQTT state topics — no REST poll, instant HA updates, and no more
//! "snap back" after a command.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::mpsc::Sender;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{HeaderValue, AUTHORIZATION, USER_AGENT};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::auth::Authenticator;
use crate::ha::HaBridge;
use crate::ha_stats::EnergyUpdate;
use crate::model::is_energy_characteristic;

/// Connect and stay connected, reconnecting with backoff on any failure.
pub async fn run(
    ws_base: String,
    auth: Arc<Mutex<Authenticator>>,
    bridge: Arc<Mutex<HaBridge>>,
    stats_tx: Sender<EnergyUpdate>,
) {
    let mut backoff = Duration::from_secs(5);
    loop {
        match connect_and_listen(&ws_base, &auth, &bridge, &stats_tx).await {
            Ok(()) => {
                debug!("websocket closed; reconnecting");
                backoff = Duration::from_secs(5);
            }
            Err(e) => warn!(error = %e, "websocket error; reconnecting"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn connect_and_listen(
    ws_base: &str,
    auth: &Arc<Mutex<Authenticator>>,
    bridge: &Arc<Mutex<HaBridge>>,
    stats_tx: &Sender<EnergyUpdate>,
) -> Result<()> {
    let token = {
        let mut a = auth.lock().await;
        a.access_token().await?
    };
    let mut request = ws_base
        .into_client_request()
        .context("building WS request")?;
    request.headers_mut().insert(
        AUTHORIZATION,
        format!("Bearer {token}").parse().context("auth header")?,
    );
    request
        .headers_mut()
        .insert(USER_AGENT, HeaderValue::from_static("ha-onecta"));

    let (mut stream, _) = tokio_tungstenite::connect_async(request)
        .await
        .context("WS connect")?;
    info!("websocket connected");

    while let Some(msg) = stream.next().await {
        match msg.context("WS read")? {
            Message::Text(text) => {
                if let Err(e) = handle_message(&text, bridge, stats_tx).await {
                    debug!(error = %e, "failed to apply WS message");
                }
            }
            Message::Close(_) => break,
            _ => {} // Ping is auto-ponged by tungstenite; ignore Binary/Pong.
        }
    }
    Ok(())
}

async fn handle_message(
    text: &str,
    bridge: &Arc<Mutex<HaBridge>>,
    stats_tx: &Sender<EnergyUpdate>,
) -> Result<()> {
    let v: Value = serde_json::from_str(text)?;
    let (Some(device_id), Some(embedded_id), Some(data)) = (
        v.get("gatewayDeviceId").and_then(Value::as_str),
        v.get("embeddedId").and_then(Value::as_str),
        v.get("data"),
    ) else {
        return Ok(());
    };
    let Some(name) = data.get("name").and_then(Value::as_str) else {
        return Ok(());
    };

    // Feed energy characteristics to the statistics importer for real-time
    // long-term-statistics updates (non-blocking; batched downstream).
    if is_energy_characteristic(name) {
        let _ = stats_tx.try_send(EnergyUpdate {
            device_id: device_id.to_string(),
            embedded_id: embedded_id.to_string(),
            char_name: name.to_string(),
            data: data.clone(),
        });
    }

    let b = bridge.lock().await;
    b.apply_ws_update(device_id, embedded_id, name, data).await
}
