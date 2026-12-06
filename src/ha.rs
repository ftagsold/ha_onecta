//! Home Assistant MQTT-discovery bridge.
//!
//! Every data point exposed by the account is mapped to an HA entity:
//!   * settable boolean / on-off  -> `switch`
//!   * settable enum (other)      -> `select`
//!   * settable number            -> `number`
//!   * read-only number/string    -> `sensor`
//!   * read-only boolean          -> `binary_sensor`
//!
//! This gives full read + control coverage without hard-coding device types.
//! A dedicated "Onecta Bridge" device surfaces connection health so a broken
//! login is visible in HA (problem binary_sensor + last error + last sync),
//! and an MQTT LWT marks every entity unavailable if the service stops.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::Result;
use rumqttc::{AsyncClient, LastWill, QoS};
use serde_json::{json, Map, Value};
use tokio::sync::Mutex;

use crate::api::ApiClient;
use crate::config::MqttConfig;
use crate::meters::{self, MeterDef};
use crate::model::{data_point_key, DataPoint, Device, EnergySeries, Kind};

/// What a command topic maps to on the API side.
#[derive(Clone)]
struct CommandTarget {
    device_id: String,
    embedded_id: String,
    characteristic: String,
    path: String,
    kind: Kind,
}

pub struct HaBridge {
    mqtt: AsyncClient,
    cfg: MqttConfig,
    api: ApiClient,
    /// command topic -> API target, filled as entities are discovered.
    commands: HashMap<String, CommandTarget>,
    /// Discovery topics already published on the current MQTT session.
    discovered: HashSet<String>,
    /// Energy meters are published (their values come from `ha_stats`,
    /// which needs Home Assistant access).
    meters_enabled: bool,
}

impl HaBridge {
    pub fn last_will(cfg: &MqttConfig) -> LastWill {
        LastWill::new(availability_topic(cfg), "offline", QoS::AtLeastOnce, true)
    }

    pub fn new(mqtt: AsyncClient, cfg: MqttConfig, api: ApiClient, meters_enabled: bool) -> Self {
        Self {
            mqtt,
            cfg,
            api,
            commands: HashMap::new(),
            discovered: HashSet::new(),
            meters_enabled,
        }
    }

    /// Called on every (re)connect and whenever Home Assistant comes online:
    /// mark online, subscribe to all command topics with one wildcard and to
    /// HA's status topic, publish the diagnostics device, and forget
    /// what was discovered so the next sync republishes every config (the
    /// broker may have lost its retained messages).
    pub async fn announce_online(&mut self) -> Result<()> {
        self.discovered.clear();
        self.mqtt
            .publish(
                availability_topic(&self.cfg),
                QoS::AtLeastOnce,
                true,
                "online",
            )
            .await?;
        let commands = format!("{}/+/+/+/set", self.cfg.base_topic);
        self.mqtt.subscribe(commands, QoS::AtLeastOnce).await?;
        // HA's birth message: HA (re)started and needs everything again.
        self.mqtt
            .subscribe(ha_status_topic(&self.cfg), QoS::AtLeastOnce)
            .await?;
        self.publish_bridge_diagnostics().await?;
        self.set_problem(false, "ok").await?;
        Ok(())
    }

    /// Topic for a bridge-level diagnostic value.
    fn bridge_topic(&self, name: &str) -> String {
        format!("{}/bridge/{name}/state", self.cfg.base_topic)
    }

    /// Discovery for the bridge's own health entities.
    async fn publish_bridge_diagnostics(&mut self) -> Result<()> {
        let device = json!({
            "identifiers": ["onecta_bridge"],
            "name": "Onecta Bridge",
            "manufacturer": "Daikin",
            "model": "ha-onecta",
        });
        let entities = [
            (
                "binary_sensor",
                "connection",
                json!({
                    "name": "Connection",
                    "payload_on": "problem",
                    "payload_off": "ok",
                    "device_class": "problem",
                }),
                "problem",
            ),
            (
                "sensor",
                "last_error",
                json!({ "name": "Last error" }),
                "last_error",
            ),
            (
                "sensor",
                "last_sync",
                json!({ "name": "Last sync", "device_class": "timestamp" }),
                "last_sync",
            ),
        ];
        for (component, object_id, mut cfg, state) in entities {
            let obj = cfg.as_object_mut().expect("json object");
            obj.insert(
                "unique_id".into(),
                format!("onecta_bridge_{object_id}").into(),
            );
            obj.insert("state_topic".into(), self.bridge_topic(state).into());
            obj.insert("entity_category".into(), "diagnostic".into());
            obj.insert(
                "availability_topic".into(),
                availability_topic(&self.cfg).into(),
            );
            obj.insert("device".into(), device.clone());
            self.publish_config(component, "onecta_bridge", object_id, &cfg)
                .await?;
        }
        Ok(())
    }

    /// Set the connection problem indicator and (on problem) the error text.
    pub async fn set_problem(&self, problem: bool, message: &str) -> Result<()> {
        let state = if problem { "problem" } else { "ok" };
        self.mqtt
            .publish(self.bridge_topic("problem"), QoS::AtLeastOnce, true, state)
            .await?;
        // Publish the error text on problem, clear it (retained) on recovery so
        // HA never shows a stale error after the connection is healthy again.
        let text = if problem { message } else { "" };
        self.mqtt
            .publish(
                self.bridge_topic("last_error"),
                QoS::AtLeastOnce,
                true,
                text,
            )
            .await?;
        Ok(())
    }

    /// Record a successful sync timestamp (RFC3339).
    async fn mark_synced(&self) -> Result<()> {
        let ts = chrono::Utc::now().to_rfc3339();
        self.mqtt
            .publish(self.bridge_topic("last_sync"), QoS::AtLeastOnce, true, ts)
            .await?;
        Ok(())
    }

    /// Publish discovery (once per MQTT session) and current state for all devices.
    pub async fn sync(&mut self, devices: &[Device]) -> Result<()> {
        for dev in devices {
            let device_block = json!({
                "identifiers": [format!("onecta_{}", dev.id)],
                "name": dev.display_name(),
                "manufacturer": "Daikin",
                "model": dev.model,
                "via_device": "onecta_bridge",
            });
            for mp in &dev.management_points {
                for dp in &mp.data_points {
                    self.sync_data_point(dev, &mp.embedded_id, dp, &device_block)
                        .await?;
                }
            }
            if self.meters_enabled {
                let series = dev
                    .management_points
                    .iter()
                    .flat_map(|mp| mp.energy.iter().map(|s| (mp.embedded_id.as_str(), s)));
                for meter in meters::meters(series) {
                    self.sync_meter(dev, &meter, &device_block).await?;
                }
            } else {
                // ha_stats removes them (and their statistics) when enabled.
                for mp in &dev.management_points {
                    for series in &mp.energy {
                        remove_period_sensor(
                            &self.mqtt,
                            &self.cfg,
                            &dev.id,
                            &mp.embedded_id,
                            series,
                        )
                        .await?;
                    }
                }
            }
        }
        self.mark_synced().await?;
        Ok(())
    }

    /// `{base}/{device}/{embedded}/{key}/{suffix}` for a data point.
    fn data_point_topic(
        &self,
        device_id: &str,
        embedded_id: &str,
        key: &str,
        suffix: &str,
    ) -> String {
        format!(
            "{}/{device_id}/{embedded_id}/{}/{suffix}",
            self.cfg.base_topic,
            sanitize(key)
        )
    }

    async fn sync_data_point(
        &mut self,
        dev: &Device,
        embedded_id: &str,
        dp: &DataPoint,
        device_block: &Value,
    ) -> Result<()> {
        let key = dp.key();
        let object_id = sanitize(&format!("{embedded_id}_{key}"));
        let state_topic = self.data_point_topic(&dev.id, embedded_id, &key, "state");
        let command_topic = self.data_point_topic(&dev.id, embedded_id, &key, "set");
        let component = component_for(dp);

        let mut cfg = json!({
            "name": label_for(dp, &key),
            "unique_id": format!("onecta_{}_{object_id}", sanitize(&dev.id)),
            "state_topic": state_topic,
            "availability_topic": availability_topic(&self.cfg),
            "device": device_block,
        });
        let obj = cfg.as_object_mut().expect("json object");
        match component {
            "switch" => {
                let (on, off) = switch_payloads(dp);
                obj.insert("payload_on".into(), on.into());
                obj.insert("payload_off".into(), off.into());
                obj.insert("state_on".into(), on.into());
                obj.insert("state_off".into(), off.into());
            }
            "select" => {
                obj.insert(
                    "options".into(),
                    json!(dp.values.clone().unwrap_or_default()),
                );
            }
            "number" => {
                for (k, v) in [("min", dp.min), ("max", dp.max), ("step", dp.step)] {
                    if let Some(v) = v {
                        obj.insert(k.into(), json!(v));
                    }
                }
                obj.insert("mode".into(), "box".into());
                apply_unit(obj, dp, &key);
            }
            "binary_sensor" => {
                obj.insert("payload_on".into(), "true".into());
                obj.insert("payload_off".into(), "false".into());
            }
            // sensor: units/device classes only for numbers (HA rejects
            // non-numeric states on a sensor with a unit or device_class).
            _ if dp.kind == Kind::Number => {
                apply_unit(obj, dp, &key);
                if obj.contains_key("device_class") {
                    obj.insert("state_class".into(), "measurement".into());
                }
            }
            _ => {}
        }

        let controllable = matches!(component, "switch" | "select" | "number");
        if controllable {
            obj.insert("command_topic".into(), command_topic.clone().into());
            self.commands.insert(
                command_topic,
                CommandTarget {
                    device_id: dev.id.clone(),
                    embedded_id: embedded_id.to_string(),
                    characteristic: dp.characteristic.clone(),
                    path: dp.path.clone(),
                    kind: dp.kind,
                },
            );
        }
        self.publish_config(component, &sanitize(&dev.id), &object_id, &cfg)
            .await?;

        // Retained QoS0; see publish_config rationale.
        self.mqtt
            .publish(
                state_topic,
                QoS::AtMostOnce,
                true,
                value_to_state(&dp.value),
            )
            .await?;
        Ok(())
    }

    /// Discovery for one lifetime energy meter. Its value is published by
    /// `ha_stats`, which knows the full history.
    async fn sync_meter(
        &mut self,
        dev: &Device,
        meter: &MeterDef,
        device_block: &Value,
    ) -> Result<()> {
        let cfg = json!({
            "name": meter.name,
            "unique_id": meters::meter_unique_id(&dev.id, &meter.key),
            "state_topic": meters::meter_state_topic(&self.cfg.base_topic, &dev.id, &meter.key),
            "unit_of_measurement": meter.unit,
            "device_class": "energy",
            // A meter that never resets; HA records its statistics live and
            // ha_stats adds the cloud history to them.
            "state_class": "total_increasing",
            "availability_topic": availability_topic(&self.cfg),
            "device": device_block,
        });
        let object_id = sanitize(&format!("meter_{}", meter.key));
        self.publish_config("sensor", &sanitize(&dev.id), &object_id, &cfg)
            .await
    }

    /// Apply a WebSocket characteristic update: republish the affected entity
    /// states immediately, without a REST poll.
    pub async fn apply_ws_update(
        &self,
        device_id: &str,
        embedded_id: &str,
        char_name: &str,
        data: &Value,
    ) -> Result<()> {
        for dp in crate::model::flatten_characteristic(char_name, data) {
            let topic = self.data_point_topic(device_id, embedded_id, &dp.key(), "state");
            self.mqtt
                .publish(topic, QoS::AtMostOnce, true, value_to_state(&dp.value))
                .await?;
        }
        Ok(())
    }

    /// Publish an HA discovery config (only once per MQTT session).
    async fn publish_config(
        &mut self,
        component: &str,
        node_id: &str,
        object_id: &str,
        payload: &Value,
    ) -> Result<()> {
        let topic = format!(
            "{}/{component}/{node_id}/{object_id}/config",
            self.cfg.discovery_prefix
        );
        if !self.discovered.insert(topic.clone()) {
            return Ok(());
        }
        // Retained QoS0: there can be hundreds of entities; QoS1 for all of them
        // overruns the broker's receive-maximum and causes packet-id collisions.
        // Retained delivery still makes HA pick these up on connect.
        self.mqtt
            .publish(topic, QoS::AtMostOnce, true, serde_json::to_vec(payload)?)
            .await?;
        Ok(())
    }

    /// Handle an incoming command message: translate and PATCH the API.
    ///
    /// The bridge lock is held only to look up the target, never across the
    /// HTTP request, so syncs and WebSocket updates are not stalled by it.
    pub async fn handle_command(
        bridge: &Arc<Mutex<Self>>,
        topic: &str,
        payload: &[u8],
    ) -> Result<()> {
        let (target, api, mqtt, state_topic) = {
            let b = bridge.lock().await;
            let Some(target) = b.commands.get(topic).cloned() else {
                return Ok(());
            };
            let key = data_point_key(&target.characteristic, &target.path);
            let state_topic =
                b.data_point_topic(&target.device_id, &target.embedded_id, &key, "state");
            (target, b.api.clone(), b.mqtt.clone(), state_topic)
        };

        let value = translate_command(target.kind, String::from_utf8_lossy(payload).trim());
        api.set_characteristic(
            &target.device_id,
            &target.embedded_id,
            &target.characteristic,
            &target.path,
            value.clone(),
        )
        .await?;
        // Echo the new value to the state topic immediately so the HA control
        // confirms at once instead of snapping back to the old retained state
        // while waiting for the WebSocket/poll to catch up.
        mqtt.publish(state_topic, QoS::AtMostOnce, true, value_to_state(&value))
            .await?;
        Ok(())
    }
}

/// HA `unique_id` of a former today / week / year energy sensor.
pub fn energy_unique_id(device_id: &str, embedded_id: &str, series: &EnergySeries) -> String {
    let object_id = sanitize(&format!("{embedded_id}_{}", series.key()));
    format!("onecta_{}_{object_id}", sanitize(device_id))
}

/// Remove a former today / week / year energy sensor: empty retained payloads
/// delete its discovery config and its retained state.
pub async fn remove_period_sensor(
    mqtt: &AsyncClient,
    cfg: &MqttConfig,
    device_id: &str,
    embedded_id: &str,
    series: &EnergySeries,
) -> Result<()> {
    let node = sanitize(device_id);
    let object_id = sanitize(&format!("{embedded_id}_{}", series.key()));
    let config = format!("{}/sensor/{node}/{object_id}/config", cfg.discovery_prefix);
    let state = format!(
        "{}/{device_id}/{embedded_id}/energy/{}/state",
        cfg.base_topic,
        sanitize(&series.key())
    );
    for topic in [config, state] {
        mqtt.publish(topic, QoS::AtMostOnce, true, Vec::<u8>::new())
            .await?;
    }
    Ok(())
}

/// Home Assistant's own online/offline topic (birth / last-will message).
pub fn ha_status_topic(cfg: &MqttConfig) -> String {
    format!("{}/status", cfg.discovery_prefix)
}

fn availability_topic(cfg: &MqttConfig) -> String {
    format!("{}/bridge/availability", cfg.base_topic)
}

/// Choose the HA component for a data point.
fn component_for(dp: &DataPoint) -> &'static str {
    if dp.settable {
        match dp.kind {
            Kind::Boolean => "switch",
            Kind::Enum => {
                if is_on_off(dp) {
                    "switch"
                } else {
                    "select"
                }
            }
            Kind::Number => "number",
            Kind::String => "sensor", // free-form settable strings (e.g. name) stay read-only
        }
    } else {
        match dp.kind {
            Kind::Boolean => "binary_sensor",
            _ => "sensor",
        }
    }
}

fn is_on_off(dp: &DataPoint) -> bool {
    matches!(&dp.values, Some(v) if v.len() == 2
        && v.iter().all(|s| matches!(s.as_str(), "on" | "off")))
}

/// Payload_on / payload_off strings for a switch.
fn switch_payloads(dp: &DataPoint) -> (&'static str, &'static str) {
    if dp.kind == Kind::Boolean {
        ("true", "false")
    } else {
        ("on", "off")
    }
}

/// Translate an MQTT command payload into the JSON value the API expects.
fn translate_command(kind: Kind, raw: &str) -> Value {
    match kind {
        Kind::Boolean => {
            let on = matches!(
                raw.to_ascii_lowercase().as_str(),
                "true" | "on" | "1" | "yes"
            );
            Value::Bool(on)
        }
        Kind::Number => match raw.parse::<f64>() {
            Ok(n) if n.fract() == 0.0 => json!(n as i64),
            Ok(n) => json!(n),
            Err(_) => Value::String(raw.to_string()),
        },
        Kind::Enum | Kind::String => Value::String(raw.to_string()),
    }
}

/// Render a JSON value as an MQTT state string.
fn value_to_state(value: &Value) -> String {
    match value {
        Value::Bool(b) => b.to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Keep only characters HA accepts in object/node ids.
pub fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Human-friendly entity name mapped to the app's UI where known, else the
/// humanized characteristic plus a distinguishing path suffix (so multi-leaf
/// characteristics never collide and leaves like `enabled` keep their context).
fn label_for(dp: &DataPoint, key: &str) -> String {
    let seg = key.rsplit('/').next().unwrap_or(key);
    let mode = extract_mode(&dp.path);
    let m = |base: &str| match &mode {
        Some(x) => format!("{base} ({x})"),
        None => base.to_string(),
    };
    match dp.characteristic.as_str() {
        // Single-leaf scalars with a known app label.
        "onOffMode" => "Power".into(),
        "operationMode" => "Operation mode".into(),
        "name" => "Name".into(),
        "ledEnabled" => "LED".into(),
        "iconId" => "Icon".into(),
        "temperatureControl" => m("Target temperature"),
        "sensoryData" => match seg {
            "roomTemperature" => "Room temperature".into(),
            "outdoorTemperature" => "Outdoor temperature".into(),
            "leavingWaterTemperature" => "Leaving water temperature".into(),
            other => humanize(other),
        },
        "fanControl" => {
            if dp.path.contains("/fanDirection/horizontal") {
                m("Swing horizontal")
            } else if dp.path.contains("/fanDirection/vertical") {
                m("Swing vertical")
            } else if dp.path.contains("/fanSpeed/modes/fixed") {
                m("Fan speed")
            } else if dp.path.contains("/fanSpeed/currentMode") {
                m("Fan speed mode")
            } else {
                m(&format!("Fan {}", path_suffix(&dp.path)))
            }
        }
        _ => {
            let base = humanize(&dp.characteristic);
            let suffix = path_suffix(&dp.path);
            let name = if suffix.is_empty() || suffix.eq_ignore_ascii_case(&base) {
                base
            } else {
                format!("{base} {}", suffix.to_lowercase())
            };
            m(&name)
        }
    }
}

/// Readable suffix from a data-point path, dropping structural tokens and the
/// operation-mode (shown separately): e.g. `/operationModes/heating/.../fixed`
/// -> "fixed", `/enabled` -> "enabled".
fn path_suffix(path: &str) -> String {
    path.split('/')
        .filter(|s| {
            !s.is_empty()
                && !matches!(
                    *s,
                    "value" | "setpoints" | "operationModes" | "modes" | "currentMode"
                )
                && !is_operation_mode(s)
        })
        .map(humanize)
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_operation_mode(s: &str) -> bool {
    matches!(
        s,
        "heating" | "cooling" | "auto" | "dry" | "fanOnly" | "domesticHotWater"
    )
}

/// Extract the operation mode (heating/cooling/auto/...) from a data-point path.
fn extract_mode(path: &str) -> Option<String> {
    let parts: Vec<&str> = path.split('/').collect();
    parts
        .iter()
        .position(|&s| s == "operationModes")
        .and_then(|i| parts.get(i + 1))
        .map(|s| s.to_string())
}

/// camelCase/`snake`/`is`-prefixed leaf -> "Readable words".
fn humanize(s: &str) -> String {
    let s = if s.len() > 2 && s.starts_with("is") && s[2..3].chars().all(|c| c.is_uppercase()) {
        &s[2..]
    } else if s.len() > 3 && s.starts_with("has") && s[3..4].chars().all(|c| c.is_uppercase()) {
        &s[3..]
    } else {
        s
    };
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    for ch in s.chars() {
        if ch == '_' || ch == '-' {
            if !cur.is_empty() {
                words.push(std::mem::take(&mut cur));
            }
        } else if ch.is_uppercase() && !cur.is_empty() {
            words.push(std::mem::take(&mut cur));
            cur.push(ch.to_ascii_lowercase());
        } else {
            cur.push(ch);
        }
    }
    if !cur.is_empty() {
        words.push(cur);
    }
    let joined = words.join(" ");
    let mut chars = joined.chars();
    match chars.next() {
        Some(f) => f.to_uppercase().collect::<String>() + chars.as_str(),
        None => joined,
    }
}

/// Set unit/device_class from the API-provided unit, else guess from the key.
fn apply_unit(obj: &mut Map<String, Value>, dp: &DataPoint, key: &str) {
    let (unit, device_class) = match dp.unit.as_deref() {
        Some(u) if u.contains('°') => (u, Some("temperature")),
        Some("%") => ("%", Some("humidity")),
        Some(u) => (u, None),
        None => {
            let k = key.to_ascii_lowercase();
            if k.contains("temperature") {
                ("°C", Some("temperature"))
            } else if k.contains("humidity") {
                ("%", Some("humidity"))
            } else {
                return;
            }
        }
    };
    obj.insert("unit_of_measurement".into(), unit.into());
    if let Some(dc) = device_class {
        obj.insert("device_class".into(), dc.into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dp(kind: Kind, settable: bool, values: Option<Vec<String>>) -> DataPoint {
        DataPoint {
            characteristic: "x".into(),
            path: String::new(),
            value: json!(0),
            settable,
            kind,
            values,
            min: None,
            max: None,
            step: None,
            unit: None,
        }
    }

    #[test]
    fn component_selection() {
        assert_eq!(component_for(&dp(Kind::Number, true, None)), "number");
        assert_eq!(component_for(&dp(Kind::Number, false, None)), "sensor");
        assert_eq!(
            component_for(&dp(Kind::Boolean, false, None)),
            "binary_sensor"
        );
        assert_eq!(
            component_for(&dp(Kind::Enum, true, Some(vec!["on".into(), "off".into()]))),
            "switch"
        );
        assert_eq!(
            component_for(&dp(
                Kind::Enum,
                true,
                Some(vec!["heating".into(), "cooling".into()])
            )),
            "select"
        );
    }

    #[test]
    fn command_translation() {
        assert_eq!(translate_command(Kind::Boolean, "on"), json!(true));
        assert_eq!(translate_command(Kind::Number, "21.5"), json!(21.5));
        assert_eq!(translate_command(Kind::Number, "21"), json!(21));
        assert_eq!(translate_command(Kind::Enum, "heating"), json!("heating"));
    }

    #[test]
    fn sanitize_and_labels() {
        assert_eq!(sanitize("a/b.c d"), "a_b_c_d");
        assert_eq!(humanize("isHolidayModeActive"), "Holiday mode active");
        assert_eq!(humanize("roomTemperature"), "Room temperature");
    }

    #[test]
    fn app_style_labels() {
        let mut setpoint = dp(Kind::Number, true, None);
        setpoint.characteristic = "temperatureControl".into();
        setpoint.path = "/operationModes/cooling/setpoints/roomTemperature".into();
        assert_eq!(
            label_for(&setpoint, &setpoint.key()),
            "Target temperature (cooling)"
        );

        let mut fan = dp(Kind::Enum, true, None);
        fan.characteristic = "fanControl".into();
        fan.path = "/operationModes/heating/fanSpeed/currentMode".into();
        assert_eq!(label_for(&fan, &fan.key()), "Fan speed mode (heating)");
    }

    #[test]
    fn units_only_on_numeric_sensors() {
        let mut temp = dp(Kind::Number, false, None);
        temp.characteristic = "sensoryData".into();
        temp.path = "/outdoorTemperature".into();
        let mut obj = Map::new();
        apply_unit(&mut obj, &temp, &temp.key());
        assert_eq!(obj["unit_of_measurement"], "°C");
        assert_eq!(obj["device_class"], "temperature");

        let mut pct = dp(Kind::Number, true, None);
        pct.unit = Some("%".into());
        let mut obj = Map::new();
        apply_unit(&mut obj, &pct, "x");
        assert_eq!(obj["device_class"], "humidity");
    }
}
