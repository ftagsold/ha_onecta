//! Per-device lifetime energy meters, built from the Onecta *Insights* series.
//!
//! | meter | source series |
//! |---|---|
//! | `consumption_<mode>` | `climateControl` / `consumptionData` / `electrical` / `<mode>` |
//! | `consumption_total` | sum of every `consumption_<mode>` |
//! | `supplied_<mode>` | `outdoorUnit` / `outputData` / `thermal` / `<mode>` |
//!
//! The outdoor unit's electrical consumption is ignored. On a multi-split
//! system it is the shared outdoor unit, reported near-identically by every
//! device. The indoor unit's consumption is what the app shows per device.
//!
//! A meter's value only ever grows: it is the running total of all history
//! (see `ha_stats`), so HA shows one continuously rising line.

use std::collections::BTreeMap;

use crate::ha::sanitize;
use crate::model::EnergySeries;

/// One cloud series of a device.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeriesKey {
    pub embedded_id: String,
    pub characteristic: String,
    pub power_type: String,
    pub mode: String,
}

impl SeriesKey {
    pub fn of(embedded_id: &str, s: &EnergySeries) -> Self {
        Self {
            embedded_id: embedded_id.to_string(),
            characteristic: s.characteristic.clone(),
            power_type: s.power_type.clone(),
            mode: s.mode.clone(),
        }
    }
}

/// A meter of one device.
#[derive(Clone, Debug, PartialEq)]
pub struct MeterDef {
    /// e.g. `consumption_heating`.
    pub key: String,
    /// e.g. "Consumption heating".
    pub name: String,
    pub unit: String,
    /// One series, or several for `consumption_total`.
    pub sources: Vec<SeriesKey>,
}

impl MeterDef {
    pub fn is_total(&self) -> bool {
        self.key == TOTAL_KEY
    }
}

const TOTAL_KEY: &str = "consumption_total";

/// The meters of one device, from its `(embedded_id, series)` pairs. Series
/// appear once per bucket (d / w / m); each source is listed once.
pub fn meters<'a>(series: impl IntoIterator<Item = (&'a str, &'a EnergySeries)>) -> Vec<MeterDef> {
    let mut out: BTreeMap<String, MeterDef> = BTreeMap::new();
    for (embedded_id, s) in series {
        let kind = match (
            embedded_id,
            s.characteristic.as_str(),
            s.power_type.as_str(),
        ) {
            ("climateControl", "consumptionData", "electrical") => "consumption",
            ("outdoorUnit", "outputData", "thermal") => "supplied",
            _ => continue,
        };
        let key = format!("{kind}_{}", snake(&s.mode));
        out.entry(key.clone()).or_insert_with(|| MeterDef {
            key,
            name: format!("{} {}", capitalize(kind), words(&s.mode)),
            unit: s.unit.clone(),
            sources: vec![SeriesKey::of(embedded_id, s)],
        });
    }
    let consumption: Vec<&MeterDef> = out
        .values()
        .filter(|m| m.key.starts_with("consumption_"))
        .collect();
    if let Some(first) = consumption.first() {
        let total = MeterDef {
            key: TOTAL_KEY.to_string(),
            name: "Consumption total".to_string(),
            unit: first.unit.clone(),
            sources: consumption.iter().flat_map(|m| m.sources.clone()).collect(),
        };
        out.insert(total.key.clone(), total);
    }
    out.into_values().collect()
}

/// HA `unique_id` of a meter.
pub fn meter_unique_id(device_id: &str, key: &str) -> String {
    format!("onecta_{}_meter_{key}", sanitize(device_id))
}

/// True for a meter's `unique_id`.
pub fn is_meter_unique_id(uid: &str) -> bool {
    uid.starts_with("onecta_") && uid.contains("_meter_")
}

/// MQTT state topic of a meter.
pub fn meter_state_topic(base_topic: &str, device_id: &str, key: &str) -> String {
    format!("{base_topic}/{device_id}/meter/{key}/state")
}

/// `domesticHotWater` -> `domestic_hot_water`.
fn snake(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_uppercase() {
            if !out.is_empty() {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else if c.is_ascii_alphanumeric() {
            out.push(c);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    out
}

/// `domesticHotWater` -> `domestic hot water`.
fn words(s: &str) -> String {
    snake(s).replace('_', " ")
}

fn capitalize(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Bucket;

    fn s(ch: &str, pt: &str, mode: &str, bucket: Bucket) -> EnergySeries {
        EnergySeries {
            characteristic: ch.into(),
            power_type: pt.into(),
            mode: mode.into(),
            bucket,
            unit: "kWh".into(),
            values: vec![0.0; 24],
        }
    }

    #[test]
    fn device_meters() {
        let series = [
            (
                "climateControl",
                s("consumptionData", "electrical", "heating", Bucket::Monthly),
            ),
            (
                "climateControl",
                s(
                    "consumptionData",
                    "electrical",
                    "heating",
                    Bucket::TwoHourly,
                ),
            ),
            (
                "climateControl",
                s("consumptionData", "electrical", "cooling", Bucket::Monthly),
            ),
            (
                "outdoorUnit",
                s("consumptionData", "electrical", "heating", Bucket::Monthly),
            ),
            (
                "outdoorUnit",
                s("outputData", "thermal", "heating", Bucket::Monthly),
            ),
            (
                "outdoorUnit",
                s("outputData", "thermal", "cooling", Bucket::Monthly),
            ),
        ];
        let m = meters(series.iter().map(|(e, s)| (*e, s)));
        let keys: Vec<&str> = m.iter().map(|m| m.key.as_str()).collect();
        assert_eq!(
            keys,
            [
                "consumption_cooling",
                "consumption_heating",
                "consumption_total",
                "supplied_cooling",
                "supplied_heating"
            ]
        );
        let heating = &m[1];
        assert_eq!(heating.name, "Consumption heating");
        assert_eq!(heating.sources.len(), 1, "one source despite two buckets");
        assert_eq!(heating.sources[0].embedded_id, "climateControl");
        let total = &m[2];
        assert!(total.is_total());
        assert_eq!(total.sources.len(), 2, "outdoor electrical ignored");
        assert_eq!(m[4].name, "Supplied heating");
    }

    #[test]
    fn mode_names() {
        assert_eq!(snake("domesticHotWater"), "domestic_hot_water");
        assert_eq!(words("domesticHotWater"), "domestic hot water");
        assert_eq!(
            meter_unique_id("fe26-69a4", "consumption_heating"),
            "onecta_fe26-69a4_meter_consumption_heating"
        );
        assert!(is_meter_unique_id(
            "onecta_fe26-69a4_meter_consumption_heating"
        ));
        assert!(!is_meter_unique_id("onecta_fe26_climateControl_onOffMode"));
    }
}
