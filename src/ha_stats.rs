//! Lifetime energy meters per device, with the full Onecta *Insights* history
//! in their long-term statistics (meters defined in [`crate::meters`]).
//!
//! Each meter is a `total_increasing` MQTT sensor whose value is the running
//! total of all history, so HA shows one continuously rising line. Statistics
//! rows carry `state` = `sum` = that running total. HA records the current hour
//! live; this module writes the cloud's real 2h / daily / monthly values into
//! the hours HA has finished:
//!
//! * **Value.** This module computes and publishes each meter's value. It is
//!   the history HA holds (older than the cloud's 24 months included) plus
//!   everything the cloud reported since.
//! * **Ownership.** Only hours HA has finished compiling are written (hour end
//!   plus 10 minutes is past). An import into an hour HA has not compiled yet
//!   would make HA's compile fail.
//! * **Anchor.** HA continues its running total from its latest 5-minute row.
//!   That row's `state` is the meter value, so `sum` must equal it. Any
//!   difference (HA started from zero) is fixed with
//!   `recorder/adjust_sum_statistics` from the ownership boundary on.
//! * **Minimal writes.** HA's rows are read back, and only rows that differ
//!   are imported. A restart imports nothing new. Nothing is stored locally,
//!   so deleting the container or its volume never duplicates or loses data.
//! * Day and month boundaries use HA's own time zone (read via `get_config`).
//! * Cleanup, once: `ha_onecta:*` statistics of older versions, and the former
//!   today / week / year sensors together with their statistics.
//!
//! Enabled by setting `HA_URL` + `HA_TOKEN` (an admin long-lived access token).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::str::FromStr;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use chrono::{TimeZone, Utc};
use chrono_tz::Tz;
use futures_util::{SinkExt, StreamExt};
use rumqttc::{AsyncClient, QoS};
use serde_json::{json, Value};
use tokio::sync::mpsc::Receiver;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tracing::{debug, info, warn};

use crate::config::{MqttConfig, Settings};
use crate::ha::{energy_unique_id, remove_period_sensor};
use crate::meters::{self, MeterDef, SeriesKey};
use crate::model::{self, Bucket, EnergySeries, ENERGY_CHARACTERISTICS};
use crate::retry::{with_timeout, Backoff};
use crate::stats_plan::{self, Arrays, Hourly, Row, Stored, HOUR};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Source of the external statistics written by older versions.
const LEGACY_SOURCE: &str = "ha_onecta";
/// Rows per `recorder/import_statistics` message.
const IMPORT_CHUNK: usize = 2000;
/// Hours are written only once HA compiled them: hour end + this <= now.
const COMPILE_MARGIN: i64 = 600;
/// Smallest running-total difference worth an adjustment (kWh).
const EPS_ADJUST: f64 = 0.0005;
/// Connect + authenticate deadline for the HA WebSocket.
const HA_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
/// Deadline for one HA WebSocket command (statistics reads can be large).
const HA_CALL_TIMEOUT: Duration = Duration::from_secs(120);

/// An energy characteristic (`consumptionData` / `outputData`) of one
/// management point: from a reconcile poll, or pushed over the Onecta WebSocket.
#[derive(Clone)]
pub struct EnergyUpdate {
    pub device_id: String,
    pub embedded_id: String,
    pub char_name: String,
    pub data: Value,
}

/// Every energy characteristic in a raw `gateway-devices` response.
pub fn energy_updates(devices: &Value) -> Vec<EnergyUpdate> {
    let str_of = |v: &Value, k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let mut out = Vec::new();
    for dev in devices.as_array().into_iter().flatten() {
        for mp in dev
            .get("managementPoints")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            for ch in ENERGY_CHARACTERISTICS {
                if let Some(node) = mp.get(ch) {
                    out.push(EnergyUpdate {
                        device_id: str_of(dev, "id"),
                        embedded_id: str_of(mp, "embeddedId"),
                        char_name: ch.to_string(),
                        data: node.clone(),
                    });
                }
            }
        }
    }
    out
}

/// Consume energy updates, publish the meters, and keep their statistics in
/// step with the cloud. Drains the channel if HA is not configured.
///
/// Home Assistant may be down at startup or restart at any time. A failed run
/// keeps its updates (newest per characteristic) and is retried with backoff,
/// merging whatever arrives meanwhile, until HA answers again.
pub async fn run(settings: Settings, mqtt: AsyncClient, mut rx: Receiver<EnergyUpdate>) {
    let (Some(url), Some(token)) = (settings.ha_url.as_deref(), settings.ha_token.as_deref())
    else {
        info!("HA_URL/HA_TOKEN not set; energy meters disabled");
        while rx.recv().await.is_some() {}
        return;
    };
    remove_legacy_history_file(&settings.token_store_path);
    let mut importer = Importer::new(
        ha_ws_url(url),
        token.to_string(),
        mqtt,
        settings.mqtt.clone(),
    );

    let mut pending = Pending::default();
    let mut backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(300));
    let mut failing = false;
    loop {
        if pending.is_empty() {
            let Some(first) = rx.recv().await else { return };
            pending.push(first);
            // Batch updates that arrive together (a poll delivers all at once).
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        while let Ok(u) = rx.try_recv() {
            pending.push(u);
        }
        let batch = pending.take();
        match importer.process(&batch).await {
            Ok(()) => {
                if failing {
                    info!("Home Assistant reachable again; energy statistics resumed");
                }
                failing = false;
                backoff.reset();
            }
            Err(e) => {
                failing = true;
                importer.forget();
                for u in batch {
                    pending.push_old(u);
                }
                let delay = backoff.next_delay();
                warn!(
                    error = %format!("{e:#}"),
                    retry_in_s = delay.as_secs(),
                    "energy statistics update failed (is Home Assistant up?)"
                );
                // Keep collecting updates while waiting.
                let wait = tokio::time::sleep(delay);
                tokio::pin!(wait);
                loop {
                    tokio::select! {
                        _ = &mut wait => break,
                        u = rx.recv() => match u {
                            Some(u) => pending.push(u),
                            None => return,
                        },
                    }
                }
            }
        }
    }
}

/// Updates not yet processed: the newest one per characteristic, in order.
#[derive(Default)]
struct Pending {
    updates: Vec<EnergyUpdate>,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.updates.is_empty()
    }

    fn position(&self, u: &EnergyUpdate) -> Option<usize> {
        self.updates.iter().position(|p| {
            p.device_id == u.device_id
                && p.embedded_id == u.embedded_id
                && p.char_name == u.char_name
        })
    }

    /// Add a new update; it replaces an older one of the same characteristic.
    fn push(&mut self, u: EnergyUpdate) {
        if let Some(i) = self.position(&u) {
            self.updates.remove(i);
        }
        self.updates.push(u);
    }

    /// Put back an update of a failed run, unless a newer one arrived.
    fn push_old(&mut self, u: EnergyUpdate) {
        if self.position(&u).is_none() {
            self.updates.insert(0, u);
        }
    }

    fn take(&mut self) -> Vec<EnergyUpdate> {
        std::mem::take(&mut self.updates)
    }
}

/// Older versions cached history in `energy_history.json` next to the token
/// store. HA is now the only store; drop the stale cache.
fn remove_legacy_history_file(token_store_path: &str) {
    let path = Path::new(token_store_path)
        .parent()
        .unwrap_or(Path::new("."))
        .join("energy_history.json");
    if path.exists() {
        match std::fs::remove_file(&path) {
            Ok(()) => info!(path = %path.display(), "removed obsolete energy history cache"),
            Err(e) => warn!(path = %path.display(), error = %e, "cannot remove obsolete cache"),
        }
    }
}

fn ha_ws_url(base: &str) -> String {
    let b = base.trim_end_matches('/');
    let b = b
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1);
    format!("{b}/api/websocket")
}

/// One meter of one device.
struct Meter {
    def: MeterDef,
    unique_id: String,
    /// What HA holds for the meter's statistic; `None` until loaded.
    stored: Option<Stored>,
    /// Last value published over MQTT.
    published: Option<f64>,
    /// History synced at least once in this process.
    synced: bool,
}

/// A former today / week / year sensor, to be removed.
struct PeriodSensor {
    device_id: String,
    embedded_id: String,
    series: EnergySeries,
}

/// The newest 5-minute row of a statistic.
#[derive(Clone, Copy, Debug)]
struct ShortTerm {
    state: f64,
    sum: f64,
}

type MeterId = (String, String);

struct Importer {
    ws_url: String,
    token: String,
    mqtt: AsyncClient,
    mqtt_cfg: MqttConfig,
    /// HA's time zone; `None` until read.
    tz: Option<Tz>,
    /// One-time cleanups done in this process.
    cleaned: bool,
    /// Latest cloud arrays per (device, series).
    series: BTreeMap<(String, SeriesKey), Arrays>,
    meters: BTreeMap<MeterId, Meter>,
    /// Former period sensors by unique_id.
    period_sensors: BTreeMap<String, PeriodSensor>,
    /// unique_id -> entity_id of this bridge's meters.
    entity_ids: HashMap<String, String>,
    registry_read: Option<Instant>,
    /// Ownership boundary of the previous run; rows from shortly before it on
    /// are re-read each run (HA keeps compiling new hours).
    last_boundary: Option<i64>,
}

impl Importer {
    fn new(ws_url: String, token: String, mqtt: AsyncClient, mqtt_cfg: MqttConfig) -> Self {
        Self {
            ws_url,
            token,
            mqtt,
            mqtt_cfg,
            tz: None,
            cleaned: false,
            series: BTreeMap::new(),
            meters: BTreeMap::new(),
            period_sensors: BTreeMap::new(),
            entity_ids: HashMap::new(),
            registry_read: None,
            last_boundary: None,
        }
    }

    /// After a failure, re-read everything from HA on the next run.
    fn forget(&mut self) {
        self.tz = None;
        self.last_boundary = None;
        for m in self.meters.values_mut() {
            m.stored = None;
        }
    }

    async fn process(&mut self, batch: &[EnergyUpdate]) -> Result<()> {
        let now = Utc::now().timestamp();
        let now_utc = Utc.timestamp_opt(now, 0).single().context("clock")?;
        let mut c = HaConn::connect(&self.ws_url, &self.token).await?;
        let tz = match self.tz {
            Some(tz) => tz,
            None => *self.tz.insert(c.time_zone().await?),
        };
        self.absorb(batch);
        if !self.cleaned {
            c.clear_legacy().await?;
            self.remove_period_sensors(&mut c).await?;
            self.cleaned = true;
        }
        self.resolve_entities(&mut c).await?;
        let boundary = (now - COMPILE_MARGIN).div_euclid(HOUR) * HOUR;
        let now_hour = now.div_euclid(HOUR) * HOUR;
        self.load(&mut c, tz, now).await?;
        let ids: Vec<String> = self.loaded().map(|(_, id)| id).collect();
        let latest = c.latest_short_term(&ids, now).await?;

        // Hourly consumption per meter: plan each single-series meter, then
        // add up the components of each total.
        let mut desired: HashMap<MeterId, Hourly> = HashMap::new();
        for (mid, meter) in &self.meters {
            let (Some(stored), false) = (&meter.stored, meter.def.is_total()) else {
                continue;
            };
            let Some(arrays) = self
                .series
                .get(&(mid.0.clone(), meter.def.sources[0].clone()))
            else {
                continue;
            };
            desired.insert(
                mid.clone(),
                stats_plan::plan(arrays, &stored.changes(), tz, now_utc),
            );
        }
        for (mid, meter) in &self.meters {
            if !meter.def.is_total() || meter.stored.is_none() {
                continue;
            }
            let parts: Option<Vec<&Hourly>> = self
                .meters
                .iter()
                .filter(|(o, m)| {
                    o.0 == mid.0
                        && !m.def.is_total()
                        && meter.def.sources.contains(&m.def.sources[0])
                })
                .map(|(o, _)| desired.get(o))
                .collect();
            if let Some(parts) = parts.filter(|p| !p.is_empty()) {
                let total = stats_plan::sum_hourly(&parts);
                desired.insert(mid.clone(), total);
            }
        }

        let (mut synced, mut rows_total, mut adjusted, mut waiting) = (0, 0, 0, 0);
        for (mid, meter) in &mut self.meters {
            let (Some(entity_id), Some(stored), Some(desired)) = (
                self.entity_ids.get(&meter.unique_id),
                meter.stored.as_mut(),
                desired.get(mid),
            ) else {
                continue;
            };
            let st = latest.get(entity_id);

            // Publish the meter value; it never decreases.
            let mut value = stats_plan::total_before(desired, stored, now_hour + HOUR);
            for floor in [meter.published, st.map(|s| s.state)].into_iter().flatten() {
                value = value.max(floor);
            }
            let value = (value * 1000.0).round() / 1000.0;
            if meter.published != Some(value) {
                let topic = meters::meter_state_topic(&self.mqtt_cfg.base_topic, &mid.0, &mid.1);
                self.mqtt
                    .publish(topic, QoS::AtMostOnce, true, value.to_string())
                    .await?;
                meter.published = Some(value);
            }

            // HA has not recorded the meter yet: nothing to continue from.
            let Some(st) = st else {
                waiting += 1;
                continue;
            };
            let delta = st.state - st.sum;
            if delta.abs() > EPS_ADJUST {
                c.adjust(entity_id, boundary, delta, &meter.def.unit)
                    .await?;
                stored.shift(boundary, delta);
                adjusted += 1;
            }
            let rows = stats_plan::rows_to_import(desired, stored, boundary);
            if !rows.is_empty() {
                c.import(entity_id, &meter.def.unit, &rows).await?;
                stats_plan::apply(stored, &rows);
                rows_total += rows.len();
            }
            if !meter.synced {
                meter.synced = true;
                synced += 1;
            }
        }
        self.last_boundary = Some(boundary);

        if synced > 0 {
            info!(
                meters = synced,
                rows = rows_total,
                adjusted,
                waiting,
                tz = %tz,
                "energy meter history synced into HA statistics"
            );
        } else if rows_total > 0 || adjusted > 0 {
            debug!(
                rows = rows_total,
                adjusted, "energy meter statistics updated"
            );
        } else if waiting > 0 {
            debug!(waiting, "waiting for HA to record the energy meters");
        }
        Ok(())
    }

    /// Fold a batch into the latest arrays and the meter definitions.
    fn absorb(&mut self, batch: &[EnergyUpdate]) {
        let mut per_device: BTreeMap<&str, Vec<(&str, EnergySeries)>> = BTreeMap::new();
        for u in batch {
            for s in model::parse_energy_series(&u.char_name, &u.data) {
                let arrays = self
                    .series
                    .entry((u.device_id.clone(), SeriesKey::of(&u.embedded_id, &s)))
                    .or_default();
                let slot = match s.bucket {
                    Bucket::Monthly => &mut arrays.m,
                    Bucket::Daily => &mut arrays.w,
                    Bucket::TwoHourly => &mut arrays.d,
                };
                *slot = Some(s.values.clone());
                self.period_sensors
                    .entry(energy_unique_id(&u.device_id, &u.embedded_id, &s))
                    .or_insert_with(|| PeriodSensor {
                        device_id: u.device_id.clone(),
                        embedded_id: u.embedded_id.clone(),
                        series: s.clone(),
                    });
                per_device
                    .entry(&u.device_id)
                    .or_default()
                    .push((&u.embedded_id, s));
            }
        }
        for (device_id, series) in per_device {
            for def in meters::meters(series.iter().map(|(e, s)| (*e, s))) {
                let mid = (device_id.to_string(), def.key.clone());
                match self.meters.get_mut(&mid) {
                    // A partial update (one characteristic) may know only some
                    // of a total's sources: keep the union.
                    Some(m) => {
                        for src in def.sources {
                            if !m.def.sources.contains(&src) {
                                m.def.sources.push(src);
                            }
                        }
                    }
                    None => {
                        let meter = Meter {
                            unique_id: meters::meter_unique_id(device_id, &def.key),
                            def,
                            stored: None,
                            published: None,
                            synced: false,
                        };
                        self.meters.insert(mid, meter);
                    }
                }
            }
        }
    }

    /// Delete the former today / week / year sensors (MQTT discovery) and then
    /// their statistics, so no orphaned statistics remain.
    async fn remove_period_sensors(&mut self, c: &mut HaConn) -> Result<()> {
        let registry = c.registry().await?;
        let entity_ids: Vec<String> = registry
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| {
                let uid = e.get("unique_id")?.as_str()?;
                self.period_sensors.contains_key(uid).then_some(())?;
                Some(e.get("entity_id")?.as_str()?.to_string())
            })
            .collect();
        for p in self.period_sensors.values() {
            remove_period_sensor(
                &self.mqtt,
                &self.mqtt_cfg,
                &p.device_id,
                &p.embedded_id,
                &p.series,
            )
            .await?;
        }
        if entity_ids.is_empty() {
            return Ok(());
        }
        // Let HA drop the entities before their statistics go, otherwise it
        // would start recording them again.
        tokio::time::sleep(Duration::from_secs(5)).await;
        info!(
            count = entity_ids.len(),
            "removed former today/week/year energy sensors and their statistics"
        );
        c.call(json!({"type": "recorder/clear_statistics", "statistic_ids": entity_ids}))
            .await?;
        Ok(())
    }

    /// Map meters to entity_ids; re-read the registry for new meters, at most
    /// once a minute.
    async fn resolve_entities(&mut self, c: &mut HaConn) -> Result<()> {
        let missing = self
            .meters
            .values()
            .any(|m| !self.entity_ids.contains_key(&m.unique_id));
        let stale = self
            .registry_read
            .is_none_or(|t| t.elapsed() > Duration::from_secs(60));
        if missing && stale {
            self.entity_ids = meter_entities(&c.registry().await?);
            self.registry_read = Some(Instant::now());
        }
        Ok(())
    }

    /// Loaded meters with their entity_id.
    fn loaded(&self) -> impl Iterator<Item = (&MeterId, String)> + '_ {
        self.meters
            .iter()
            .filter(|(_, m)| m.stored.is_some())
            .filter_map(|(mid, m)| Some((mid, self.entity_ids.get(&m.unique_id)?.clone())))
    }

    /// Load new meters fully; re-read the recent hours of the others.
    async fn load(&mut self, c: &mut HaConn, tz: Tz, now: i64) -> Result<()> {
        let now_utc = Utc.timestamp_opt(now, 0).single().context("clock")?;
        if let Some(prev) = self.last_boundary {
            let ids: Vec<String> = self.loaded().map(|(_, id)| id).collect();
            let rows = c.hourly(&ids, prev - 2 * HOUR).await?;
            for meter in self.meters.values_mut() {
                let (Some(id), Some(stored)) =
                    (self.entity_ids.get(&meter.unique_id), meter.stored.as_mut())
                else {
                    continue;
                };
                for &(start, sum, state) in rows.get(id).into_iter().flatten() {
                    stored.sums.insert(start, sum);
                    stored.states.insert(start, state);
                }
            }
        }
        for (mid, meter) in &mut self.meters {
            if meter.stored.is_some() {
                continue;
            }
            let Some(id) = self.entity_ids.get(&meter.unique_id) else {
                continue;
            };
            // The total spans the same window as its sources.
            let start = meter
                .def
                .sources
                .iter()
                .filter_map(|src| self.series.get(&(mid.0.clone(), src.clone())))
                .map(|a| stats_plan::window_start(a, tz, now_utc))
                .min()
                .unwrap_or(now);
            meter.stored = Some(c.load(id, start).await?);
        }
        Ok(())
    }
}

/// `ha_onecta:*` statistics, written by older versions of this bridge.
fn legacy_statistic_ids(statistics: &Value) -> Vec<String> {
    statistics
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s.get("source").and_then(Value::as_str) == Some(LEGACY_SOURCE))
        .filter_map(|s| s.get("statistic_id")?.as_str().map(str::to_string))
        .collect()
}

/// unique_id -> entity_id of this bridge's meters.
fn meter_entities(registry: &Value) -> HashMap<String, String> {
    registry
        .as_array()
        .into_iter()
        .flatten()
        .filter(|e| e.get("platform").and_then(Value::as_str) == Some("mqtt"))
        .filter_map(|e| {
            let uid = e.get("unique_id")?.as_str()?;
            if !meters::is_meter_unique_id(uid) {
                return None;
            }
            Some((uid.to_string(), e.get("entity_id")?.as_str()?.to_string()))
        })
        .collect()
}

fn rfc3339(ts: i64) -> String {
    Utc.timestamp_opt(ts, 0)
        .single()
        .map(|t| t.to_rfc3339())
        .unwrap_or_default()
}

/// `start` (ms) of a statistics row, as unix seconds.
fn row_start(r: &Value) -> Option<i64> {
    Some((r.get("start")?.as_f64()? / 1000.0) as i64)
}

/// One authenticated HA WebSocket API session.
struct HaConn {
    ws: Ws,
    id: u64,
}

impl HaConn {
    /// Connect and authenticate. A dead or half-open HA fails within
    /// [`HA_CONNECT_TIMEOUT`] instead of hanging the importer.
    async fn connect(url: &str, token: &str) -> Result<Self> {
        with_timeout(HA_CONNECT_TIMEOUT, "HA WS connect", async {
            let (mut ws, _) = tokio_tungstenite::connect_async(url)
                .await
                .context("HA WS connect")?;
            expect_type(&mut ws, "auth_required").await?;
            ws.send(Message::Text(
                json!({"type": "auth", "access_token": token}).to_string(),
            ))
            .await?;
            expect_type(&mut ws, "auth_ok")
                .await
                .context("HA auth (check HA_TOKEN)")?;
            Ok(Self { ws, id: 0 })
        })
        .await
    }

    /// Send one command and return its `result`; error if HA rejects it or
    /// does not answer within [`HA_CALL_TIMEOUT`].
    async fn call(&mut self, msg: Value) -> Result<Value> {
        let kind = msg["type"].as_str().unwrap_or_default().to_string();
        with_timeout(HA_CALL_TIMEOUT, &format!("HA {kind}"), self.call_inner(msg)).await
    }

    async fn call_inner(&mut self, mut msg: Value) -> Result<Value> {
        self.id += 1;
        let id = self.id;
        msg["id"] = json!(id);
        let kind = msg["type"].as_str().unwrap_or_default().to_string();
        self.ws.send(Message::Text(msg.to_string())).await?;
        while let Some(m) = self.ws.next().await {
            let Message::Text(t) = m.context("HA WS read")? else {
                continue;
            };
            let v: Value = serde_json::from_str(&t)?;
            if v.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            if v.get("success").and_then(Value::as_bool) != Some(true) {
                bail!("HA rejected {kind}: {}", v.get("error").unwrap_or(&v));
            }
            return Ok(v.get("result").cloned().unwrap_or(Value::Null));
        }
        bail!("HA websocket closed before the {kind} result")
    }

    async fn time_zone(&mut self) -> Result<Tz> {
        let cfg = self.call(json!({"type": "get_config"})).await?;
        let name = cfg
            .get("time_zone")
            .and_then(Value::as_str)
            .context("HA config has no time_zone")?;
        Tz::from_str(name).map_err(|e| anyhow!("unknown HA time zone {name}: {e}"))
    }

    async fn clear_legacy(&mut self) -> Result<()> {
        let statistics = self
            .call(json!({"type": "recorder/list_statistic_ids"}))
            .await?;
        let ids = legacy_statistic_ids(&statistics);
        if !ids.is_empty() {
            info!(count = ids.len(), ids = ?ids, "removing statistics left by older versions");
            self.call(json!({"type": "recorder/clear_statistics", "statistic_ids": ids}))
                .await?;
        }
        Ok(())
    }

    async fn registry(&mut self) -> Result<Value> {
        self.call(json!({"type": "config/entity_registry/list"}))
            .await
    }

    /// Hourly rows (start, sum, state) per statistic from `start` on.
    async fn hourly(
        &mut self,
        ids: &[String],
        start: i64,
    ) -> Result<HashMap<String, Vec<(i64, f64, f64)>>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let result = self
            .call(json!({
                "type": "recorder/statistics_during_period",
                "start_time": rfc3339(start),
                "statistic_ids": ids,
                "period": "hour",
                "types": ["sum", "state"],
            }))
            .await?;
        Ok(ids
            .iter()
            .map(|id| {
                let rows = result
                    .get(id)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|r| {
                        let sum = r.get("sum")?.as_f64()?;
                        let state = r.get("state").and_then(Value::as_f64).unwrap_or(0.0);
                        Some((row_start(r)?, sum, state))
                    })
                    .collect();
                (id.clone(), rows)
            })
            .collect())
    }

    /// Read what HA holds for `id` from `start` (a local month start) on.
    async fn load(&mut self, id: &str, start: i64) -> Result<Stored> {
        // Monthly aggregates carry each month's last sum: the last one before
        // `start` is the running total the window continues from.
        let months = self
            .call(json!({
                "type": "recorder/statistics_during_period",
                "start_time": "1970-01-01T00:00:00+00:00",
                "end_time": rfc3339(start),
                "statistic_ids": [id],
                "period": "month",
                "types": ["sum"],
            }))
            .await?;
        let baseline = months
            .get(id)
            .and_then(Value::as_array)
            .and_then(|rows| rows.last())
            .and_then(|r| r.get("sum"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let mut stored = Stored {
            start,
            baseline,
            ..Default::default()
        };
        let ids = [id.to_string()];
        for (s, sum, state) in self
            .hourly(&ids, start)
            .await?
            .remove(id)
            .unwrap_or_default()
        {
            stored.sums.insert(s, sum);
            stored.states.insert(s, state);
        }
        Ok(stored)
    }

    /// Newest 5-minute row of each statistic, from the last half hour.
    async fn latest_short_term(
        &mut self,
        ids: &[String],
        now: i64,
    ) -> Result<HashMap<String, ShortTerm>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let result = self
            .call(json!({
                "type": "recorder/statistics_during_period",
                "start_time": rfc3339(now - 1800),
                "statistic_ids": ids,
                "period": "5minute",
                "types": ["sum", "state"],
            }))
            .await?;
        Ok(ids
            .iter()
            .filter_map(|id| {
                let r = result.get(id)?.as_array()?.last()?;
                let st = ShortTerm {
                    state: r.get("state")?.as_f64()?,
                    sum: r.get("sum")?.as_f64()?,
                };
                Some((id.clone(), st))
            })
            .collect())
    }

    /// Shift HA's running total of `id` by `delta` from `start` on (hourly and
    /// 5-minute rows), so HA's own recording continues from the true total.
    async fn adjust(&mut self, id: &str, start: i64, delta: f64, unit: &str) -> Result<()> {
        self.call(json!({
            "type": "recorder/adjust_sum_statistics",
            "statistic_id": id,
            "start_time": rfc3339(start),
            "adjustment": delta,
            "adjustment_unit_of_measurement": unit,
        }))
        .await?;
        Ok(())
    }

    async fn import(&mut self, id: &str, unit: &str, rows: &[Row]) -> Result<()> {
        let unit_class = matches!(unit, "Wh" | "kWh" | "MWh").then_some("energy");
        for chunk in rows.chunks(IMPORT_CHUNK) {
            let stats: Vec<Value> = chunk
                .iter()
                // Lifetime meter: the state is the running total itself.
                .map(|r| json!({"start": rfc3339(r.start), "state": r.sum, "sum": r.sum}))
                .collect();
            // Same metadata HA itself records for a total_increasing sensor.
            self.call(json!({
                "type": "recorder/import_statistics",
                "metadata": {
                    "has_mean": false,
                    "mean_type": 0,
                    "has_sum": true,
                    "name": Value::Null,
                    "source": "recorder",
                    "statistic_id": id,
                    "unit_class": unit_class,
                    "unit_of_measurement": unit,
                },
                "stats": stats,
            }))
            .await?;
        }
        Ok(())
    }
}

async fn expect_type(ws: &mut Ws, want: &str) -> Result<()> {
    while let Some(item) = ws.next().await {
        let Message::Text(text) = item.context("HA WS read")? else {
            continue;
        };
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            match v.get("type").and_then(Value::as_str) {
                Some(t) if t == want => return Ok(()),
                Some("auth_invalid") => bail!("HA auth invalid"),
                _ => {}
            }
        }
    }
    bail!("HA websocket closed before {want}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_url_from_base() {
        assert_eq!(
            ha_ws_url("http://ha.local:8123/"),
            "ws://ha.local:8123/api/websocket"
        );
        assert_eq!(
            ha_ws_url("https://ha.example"),
            "wss://ha.example/api/websocket"
        );
    }

    #[test]
    fn legacy_selection_is_narrow() {
        let stats = json!([
            {"statistic_id": "ha_onecta:2477555e_climatecontrol_electrical_heating_daily", "source": "ha_onecta"},
            {"statistic_id": "sensor.bar_consumption_heating", "source": "recorder"},
            {"statistic_id": "daikin_onecta:x", "source": "daikin_onecta"},
        ]);
        assert_eq!(
            legacy_statistic_ids(&stats),
            vec!["ha_onecta:2477555e_climatecontrol_electrical_heating_daily"]
        );
    }

    #[test]
    fn meter_entities_are_this_bridges_only() {
        let registry = json!([
            {"platform": "mqtt", "entity_id": "sensor.bar_consumption_heating",
             "unique_id": "onecta_fe26-69a4_meter_consumption_heating"},
            {"platform": "mqtt", "entity_id": "sensor.bar_room_temperature",
             "unique_id": "onecta_fe26-69a4_climateControl_sensoryData_roomTemperature"},
            {"platform": "other", "entity_id": "sensor.x",
             "unique_id": "onecta_y_meter_z"},
        ]);
        let map = meter_entities(&registry);
        assert_eq!(map.len(), 1);
        assert_eq!(
            map["onecta_fe26-69a4_meter_consumption_heating"],
            "sensor.bar_consumption_heating"
        );
    }

    #[test]
    fn pending_keeps_newest_per_characteristic() {
        let u = |dev: &str, ch: &str, v: i64| EnergyUpdate {
            device_id: dev.into(),
            embedded_id: "climateControl".into(),
            char_name: ch.into(),
            data: json!(v),
        };
        let mut p = Pending::default();
        p.push(u("a", "consumptionData", 1));
        p.push(u("b", "consumptionData", 1));
        p.push(u("a", "consumptionData", 2));
        let failed = p.take();
        assert_eq!(failed.len(), 2);
        // A newer update arrives while the failed run waits for its retry.
        p.push(u("a", "consumptionData", 3));
        for f in failed {
            p.push_old(f);
        }
        let got: Vec<(String, Value)> = p
            .take()
            .into_iter()
            .map(|u| (u.device_id, u.data))
            .collect();
        assert_eq!(
            got,
            vec![("b".to_string(), json!(1)), ("a".to_string(), json!(3))]
        );
    }

    #[test]
    fn energy_updates_cover_every_management_point() {
        let devices = json!([{
            "id": "dev1",
            "managementPoints": [
                {"embeddedId": "gateway"},
                {"embeddedId": "climateControl",
                 "consumptionData": {"value": {"electrical": {"unit": "kWh", "heating": {"m": [1.0]}}}}},
                {"embeddedId": "outdoorUnit", "outputData": {"value": {}}},
            ]
        }]);
        let u = energy_updates(&devices);
        assert_eq!(u.len(), 2);
        assert_eq!(u[1].embedded_id, "outdoorUnit");
    }
}
