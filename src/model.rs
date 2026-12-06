//! Generic normalisation of the Onecta `gateway-devices` response.
//!
//! The Onecta data model is a nested tree. Each device has one or more
//! *management points* (`climateControl`, `domesticHotWaterTank`, `gateway`,
//! `indoorUnit`, ...). Each management point has *characteristics*; a
//! characteristic is either a simple data point (`{"value": 21, "settable":
//! true, ...}`) or a tree of nested data points (e.g. `temperatureControl`
//! holds `operationModes/heating/setpoints/roomTemperature`).
//!
//! Rather than hard-code device types, we flatten every characteristic into a
//! flat list of [`DataPoint`] leaves. Each leaf keeps the JSON-pointer `path`
//! inside its characteristic so it can be written back with the exact PATCH the
//! app uses. This gives full coverage of whatever the account exposes.

use serde_json::Value;

/// Characteristics that carry the app's *Insights* energy history.
pub const ENERGY_CHARACTERISTICS: [&str; 2] = ["consumptionData", "outputData"];

/// True for `consumptionData` / `outputData`.
pub fn is_energy_characteristic(name: &str) -> bool {
    ENERGY_CHARACTERISTICS.contains(&name)
}

/// A single writable or readable leaf value.
#[derive(Clone, Debug)]
pub struct DataPoint {
    /// Top-level characteristic name, e.g. `temperatureControl`, `onOffMode`.
    pub characteristic: String,
    /// JSON pointer from the characteristic root to this leaf; empty for a
    /// top-level scalar. Used as the `path` in a PATCH.
    pub path: String,
    pub value: Value,
    pub settable: bool,
    pub kind: Kind,
    /// Allowed string values for an enum.
    pub values: Option<Vec<String>>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub step: Option<f64>,
    /// Unit of measurement if the data point declares one (e.g. `°C`).
    pub unit: Option<String>,
}

impl DataPoint {
    /// A stable identifier for this leaf within its management point,
    /// e.g. `temperatureControl/operationModes/heating/setpoints/roomTemperature`.
    pub fn key(&self) -> String {
        data_point_key(&self.characteristic, &self.path)
    }
}

/// `characteristic` + JSON pointer `path` -> stable data-point key.
pub fn data_point_key(characteristic: &str, path: &str) -> String {
    format!("{characteristic}{path}")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Boolean,
    Number,
    /// String with a fixed set of allowed values (`values`).
    Enum,
    String,
}

/// One raw energy series from a `consumptionData` / `outputData`
/// characteristic: `value.<powerType>.<mode>.<bucket>: [numbers]`.
#[derive(Clone, Debug)]
pub struct EnergySeries {
    /// Source characteristic: `consumptionData` or `outputData`.
    pub characteristic: String,
    /// `electrical` (consumption) or `thermal` (heat output).
    pub power_type: String,
    /// `heating`, `cooling`, `domesticHotWater`, ...
    pub mode: String,
    pub bucket: Bucket,
    pub unit: String,
    /// Calendar-aligned, oldest first. The array spans two periods; the latter
    /// half is the current one: `d` = yesterday + today in 2h slots, `w` =
    /// last + this week (Mon..Sun), `m` = last + this year (Jan..Dec).
    pub values: Vec<f64>,
}

/// Bucket granularity of an energy series.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bucket {
    /// `d`: 2-hour slots, current period = today.
    TwoHourly,
    /// `w`: daily slots, current period = this week.
    Daily,
    /// `m`: monthly slots, current period = this year.
    Monthly,
}

impl Bucket {
    fn from_api(s: &str) -> Option<Self> {
        match s {
            "d" => Some(Self::TwoHourly),
            "w" => Some(Self::Daily),
            "m" => Some(Self::Monthly),
            _ => None,
        }
    }

    /// Name of the current period this bucket aggregates to.
    pub fn period(self) -> &'static str {
        match self {
            Self::TwoHourly => "today",
            Self::Daily => "week",
            Self::Monthly => "year",
        }
    }
}

impl EnergySeries {
    /// Stable key, e.g. `consumptionData_electrical_heating_today`.
    pub fn key(&self) -> String {
        format!(
            "{}_{}_{}_{}",
            self.characteristic,
            self.power_type,
            self.mode,
            self.bucket.period()
        )
    }
}

#[derive(Clone, Debug)]
pub struct ManagementPoint {
    pub embedded_id: String,
    /// Human name if the point exposes one.
    pub name: Option<String>,
    pub data_points: Vec<DataPoint>,
    pub energy: Vec<EnergySeries>,
}

#[derive(Clone, Debug)]
pub struct Device {
    pub id: String,
    pub model: Option<String>,
    pub management_points: Vec<ManagementPoint>,
}

impl Device {
    /// A display name: the first management-point name, else the device id.
    pub fn display_name(&self) -> String {
        self.management_points
            .iter()
            .find_map(|mp| mp.name.clone())
            .unwrap_or_else(|| self.id.clone())
    }
}

/// Parse the whole `gateway-devices` array.
pub fn parse_devices(root: &Value) -> Vec<Device> {
    root.as_array()
        .map(|arr| arr.iter().map(parse_device).collect())
        .unwrap_or_default()
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn parse_device(dev: &Value) -> Device {
    let model = dev
        .get("deviceModel")
        .or_else(|| dev.get("type"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let management_points = dev
        .get("managementPoints")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(parse_mp).collect())
        .unwrap_or_default();
    Device {
        id: str_field(dev, "id"),
        model,
        management_points,
    }
}

fn parse_mp(mp: &Value) -> ManagementPoint {
    let mut data_points = Vec::new();
    let mut energy = Vec::new();
    for (name, characteristic) in mp.as_object().into_iter().flatten() {
        // Skip the structural fields that are not characteristics.
        if matches!(
            name.as_str(),
            "embeddedId"
                | "managementPointType"
                | "managementPointCategory"
                | "managementPointSubType"
        ) {
            continue;
        }
        if is_energy_characteristic(name) {
            energy.extend(parse_energy_series(name, characteristic));
        }
        flatten(name, "", characteristic, &mut data_points);
    }

    let name = data_points
        .iter()
        .find(|dp| dp.characteristic == "name")
        .and_then(|dp| dp.value.as_str().map(str::to_string));

    ManagementPoint {
        embedded_id: str_field(mp, "embeddedId"),
        name,
        data_points,
        energy,
    }
}

/// Flatten a single characteristic object (as delivered by the WebSocket `data`
/// field) into leaf data points.
pub fn flatten_characteristic(name: &str, node: &Value) -> Vec<DataPoint> {
    let mut out = Vec::new();
    flatten(name, "", node, &mut out);
    out
}

/// Parse a `consumptionData` / `outputData` characteristic into raw series.
pub fn parse_energy_series(name: &str, node: &Value) -> Vec<EnergySeries> {
    let mut out = Vec::new();
    let Some(value) = node.get("value").and_then(Value::as_object) else {
        return out;
    };
    for (power_type, pv) in value {
        let Some(pvo) = pv.as_object() else { continue };
        let unit = pvo
            .get("unit")
            .and_then(Value::as_str)
            .unwrap_or("kWh")
            .to_string();
        for (mode, mv) in pvo {
            let Some(mvo) = mv.as_object() else { continue }; // also skips "unit"
            for (bucket, arr) in mvo {
                let Some(bucket) = Bucket::from_api(bucket) else {
                    continue;
                };
                let Some(a) = arr.as_array() else { continue };
                // Calendar-aligned: keep every slot so indexes stay meaningful.
                let values: Vec<f64> = a.iter().map(|v| v.as_f64().unwrap_or(0.0)).collect();
                if values.is_empty() {
                    continue;
                }
                out.push(EnergySeries {
                    characteristic: name.to_string(),
                    power_type: power_type.clone(),
                    mode: mode.clone(),
                    bucket,
                    unit: unit.clone(),
                    values,
                });
            }
        }
    }
    out
}

/// Recursively flatten a characteristic (or sub-node) into leaf data points.
fn flatten(characteristic: &str, pointer: &str, node: &Value, out: &mut Vec<DataPoint>) {
    let Some(obj) = node.as_object() else { return };

    match obj.get("value") {
        // Nested tree: recurse into the value object, extending the pointer.
        Some(Value::Object(inner)) => {
            for (k, v) in inner {
                flatten(characteristic, &format!("{pointer}/{k}"), v, out);
            }
        }
        // Schedules and similar collections are not exposed as entities.
        Some(Value::Array(_)) => {}
        // Scalar leaf.
        Some(value) => {
            let values: Option<Vec<String>> =
                obj.get("values").and_then(Value::as_array).map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                });
            out.push(DataPoint {
                characteristic: characteristic.to_string(),
                path: pointer.to_string(),
                value: value.clone(),
                settable: obj
                    .get("settable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                kind: classify(value, values.is_some()),
                values,
                min: obj.get("minValue").and_then(Value::as_f64),
                max: obj.get("maxValue").and_then(Value::as_f64),
                step: obj.get("stepValue").and_then(Value::as_f64),
                unit: obj.get("unit").and_then(Value::as_str).map(str::to_string),
            });
        }
        // Not a leaf: recurse into child objects (intermediate tree nodes).
        None => {
            for (k, v) in obj {
                if v.is_object() {
                    flatten(characteristic, &format!("{pointer}/{k}"), v, out);
                }
            }
        }
    }
}

fn classify(value: &Value, has_values: bool) -> Kind {
    match value {
        Value::Bool(_) => Kind::Boolean,
        Value::Number(_) => Kind::Number,
        _ if has_values => Kind::Enum,
        _ => Kind::String,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn flattens_scalar_and_nested() {
        let dev = json!([{
            "id": "dev1",
            "deviceModel": "Altherma",
            "managementPoints": [{
                "embeddedId": "climateControl",
                "managementPointType": "climateControl",
                "name": {"value": "Living room", "settable": true, "maxLength": 30},
                "onOffMode": {"value": "on", "settable": true, "values": ["on", "off"]},
                "operationMode": {"value": "heating", "settable": true, "values": ["heating","cooling","auto"]},
                "temperatureControl": {"settable": true, "value": {
                    "operationModes": {"heating": {"setpoints": {"roomTemperature": {
                        "value": 21.0, "settable": true, "minValue": 12.0, "maxValue": 30.0, "stepValue": 0.5
                    }}}}
                }},
                "sensoryData": {"ref": "#/x", "value": {
                    "roomTemperature": {"value": 20.5, "settable": false}
                }}
            }]
        }]);
        let devices = parse_devices(&dev);
        assert_eq!(devices.len(), 1);
        let mp = &devices[0].management_points[0];
        assert_eq!(mp.name.as_deref(), Some("Living room"));
        assert_eq!(devices[0].display_name(), "Living room");

        let setpoint = mp
            .data_points
            .iter()
            .find(|d| {
                d.key() == "temperatureControl/operationModes/heating/setpoints/roomTemperature"
            })
            .expect("nested setpoint flattened");
        assert_eq!(
            setpoint.path,
            "/operationModes/heating/setpoints/roomTemperature"
        );
        assert_eq!(setpoint.kind, Kind::Number);
        assert_eq!(setpoint.min, Some(12.0));
        assert_eq!(setpoint.max, Some(30.0));
        assert_eq!(setpoint.step, Some(0.5));
        assert!(setpoint.settable);

        let onoff = mp
            .data_points
            .iter()
            .find(|d| d.characteristic == "onOffMode")
            .unwrap();
        assert_eq!(onoff.kind, Kind::Enum);

        let room = mp
            .data_points
            .iter()
            .find(|d| d.key() == "sensoryData/roomTemperature")
            .unwrap();
        assert!(!room.settable);
        assert_eq!(room.value.as_f64(), Some(20.5));
    }

    #[test]
    fn parses_energy_series() {
        let node = json!({"value": {"electrical": {
            "unit": "kWh",
            "heating": {
                "d": [1.0, 1.0, 2.0, 3.0],
                "m": [10.0, 20.0, 30.0, 40.5],
                "x": [9.0]
            }
        }}});
        let series = parse_energy_series("consumptionData", &node);
        assert_eq!(series.len(), 2, "unknown bucket `x` skipped");

        let today = series
            .iter()
            .find(|s| s.bucket == Bucket::TwoHourly)
            .unwrap();
        assert_eq!(today.key(), "consumptionData_electrical_heating_today");
        assert_eq!(today.unit, "kWh");

        let year = series.iter().find(|s| s.bucket == Bucket::Monthly).unwrap();
        assert_eq!(year.values.len(), 4);
    }
}
