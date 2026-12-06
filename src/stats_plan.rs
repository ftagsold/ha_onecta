//! Pure planning for the energy statistics import (no I/O).
//!
//! Input: one Onecta *Insights* series (`m` / `w` / `d` arrays) plus the
//! hourly statistics Home Assistant already holds for it. Output: the hourly
//! consumption HA should hold, and the minimal rows to import to get there.
//!
//! The cloud arrays are calendar-aligned (verified against live data):
//!
//! | array | length | layout |
//! |---|---|---|
//! | `m` | 24 | Jan..Dec of last year, then Jan..Dec of this year |
//! | `w` | 14 | Mon..Sun of last week, then Mon..Sun of this week |
//! | `d` | 24 | 12 two-hour slots of yesterday, then 12 of today |
//!
//! Future slots are 0. The current slot, day, and month are partial and grow.
//!
//! HA keeps hourly statistics only, so the levels are merged into one hourly
//! series. The app's totals are reproduced exactly at every level:
//!
//! * `d` days (yesterday, today): each 2h slot is split over its two hours.
//! * other `w` days: the day total is kept on hours HA already holds for that
//!   day (rescaled if needed). With no such hours, it is spread evenly over the
//!   day.
//! * the rest of each `m` month (days before the `w` window): handled the same
//!   way, spread evenly per day.
//! * growth of the current period with no finer data goes to the hours since
//!   the last recorded consumption. This is a meter-like real-time update.
//!
//! Detail that HA already holds is never coarsened. A day imported at 2h
//! resolution keeps that resolution after it leaves the cloud's `d` window.
//! HA is the only store, so nothing local has to survive.
//!
//! The hourly consumption is written onto a lifetime meter as HA's own
//! statistics rows, with `state` = `sum` = the running total.

use std::collections::BTreeMap;

use chrono::{DateTime, Datelike, Duration, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;

pub const HOUR: i64 = 3600;
/// Tolerance for period totals. The cloud resolution is 0.1 kWh.
const EPS_TOTAL: f64 = 0.005;
/// Tolerance for comparing a planned cumulative sum with HA's stored sum.
const EPS_SUM: f64 = 0.0005;

/// Raw calendar-aligned arrays of one series, as delivered by the cloud.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Arrays {
    pub m: Option<Vec<f64>>,
    pub w: Option<Vec<f64>>,
    pub d: Option<Vec<f64>>,
}

/// Hourly consumption, keyed by hour start (unix seconds, UTC hour aligned).
pub type Hourly = BTreeMap<i64, f64>;

/// What HA holds for one statistic, from `start` (a local month start) on.
#[derive(Clone, Debug, Default)]
pub struct Stored {
    /// Local month start the rows were loaded from (unix seconds).
    pub start: i64,
    /// Cumulative sum of the last row before `start`; 0 when none.
    pub baseline: f64,
    /// Hour start -> cumulative sum, for every row at or after `start`.
    pub sums: BTreeMap<i64, f64>,
    /// Hour start -> `state` column of the same rows.
    pub states: BTreeMap<i64, f64>,
}

impl Stored {
    /// Per-hour consumption derived from the stored cumulative sums. A drop
    /// (e.g. where HA's live recording started from zero) is no consumption.
    pub fn changes(&self) -> Hourly {
        let mut prev = self.baseline;
        self.sums
            .iter()
            .map(|(&k, &s)| {
                let v = (s - prev).max(0.0);
                prev = s;
                (k, v)
            })
            .collect()
    }

    /// Shift every sum at or after `from` by `delta` (mirrors an HA
    /// `adjust_sum_statistics` call).
    pub fn shift(&mut self, from: i64, delta: f64) {
        for (_, s) in self.sums.range_mut(from..) {
            *s += delta;
        }
    }
}

/// One row to import: hour start and running total (also the meter state).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Row {
    pub start: i64,
    pub sum: f64,
}

/// Local midnight of `date` as unix seconds, floored to the UTC hour.
fn midnight(tz: Tz, date: NaiveDate) -> i64 {
    local_hour(tz, date, 0)
}

/// Local `date` + `hour`:00 as unix seconds, floored to the UTC hour.
/// A non-existent local time (DST gap) resolves to the next valid hour.
fn local_hour(tz: Tz, date: NaiveDate, hour: u32) -> i64 {
    let mut h = hour;
    loop {
        if let Some(t) = date
            .and_hms_opt(h, 0, 0)
            .and_then(|naive| tz.from_local_datetime(&naive).earliest())
        {
            return floor_hour(t.timestamp());
        }
        if h >= 23 {
            // Unreachable for real zones; fall back to UTC wall time.
            return floor_hour(date.and_hms_opt(hour, 0, 0).unwrap().and_utc().timestamp());
        }
        h += 1;
    }
}

fn floor_hour(ts: i64) -> i64 {
    ts.div_euclid(HOUR) * HOUR
}

fn month_start(date: NaiveDate) -> NaiveDate {
    date.with_day(1).expect("day 1 exists")
}

fn next_month(date: NaiveDate) -> NaiveDate {
    let (y, m) = if date.month() == 12 {
        (date.year() + 1, 1)
    } else {
        (date.year(), date.month() + 1)
    };
    NaiveDate::from_ymd_opt(y, m, 1).expect("valid month start")
}

/// Monday of last week (the first day of the `w` array).
fn w_start(today: NaiveDate) -> NaiveDate {
    today - Duration::days(today.weekday().num_days_from_monday() as i64 + 7)
}

/// First day of the `m` array: Jan 1 of the first year it covers.
fn m_start(m: &[f64], today: NaiveDate) -> Option<NaiveDate> {
    if m.is_empty() || !m.len().is_multiple_of(12) {
        return None;
    }
    let years = (m.len() / 12) as i32;
    NaiveDate::from_ymd_opt(today.year() - years + 1, 1, 1)
}

/// Earliest local month start the plan may touch, as unix seconds. Load HA
/// rows from here on.
pub fn window_start(arrays: &Arrays, tz: Tz, now: DateTime<Utc>) -> i64 {
    let today = now.with_timezone(&tz).date_naive();
    let first = arrays
        .m
        .as_deref()
        .and_then(|m| m_start(m, today))
        .or_else(|| arrays.w.as_ref().map(|_| w_start(today)))
        .unwrap_or(today - Duration::days(1));
    midnight(tz, month_start(first))
}

/// Day totals from the finest daily source: `w`, else whole `d` days.
fn day_totals(arrays: &Arrays, today: NaiveDate) -> BTreeMap<NaiveDate, f64> {
    let mut out = BTreeMap::new();
    if let Some(w) = arrays.w.as_deref().filter(|w| w.len() == 14) {
        let start = w_start(today);
        for (j, &v) in w.iter().enumerate() {
            let day = start + Duration::days(j as i64);
            if day <= today {
                out.insert(day, v);
            }
        }
    } else if let Some(d) = arrays.d.as_deref().filter(|d| d.len() == 24) {
        for (k, day) in [today - Duration::days(1), today].into_iter().enumerate() {
            out.insert(day, d[k * 12..(k + 1) * 12].iter().sum());
        }
    }
    out
}

/// Compute the hourly consumption HA should hold.
///
/// `existing` is HA's current per-hour consumption (see [`Stored::changes`]).
/// Hours outside the cloud's windows are returned unchanged.
pub fn plan(arrays: &Arrays, existing: &Hourly, tz: Tz, now: DateTime<Utc>) -> Hourly {
    let mut out = existing.clone();
    let today = now.with_timezone(&tz).date_naive();
    let now_hour = floor_hour(now.timestamp());
    let end_of = |date: NaiveDate| midnight(tz, date).min(now_hour + HOUR);

    let days = day_totals(arrays, today);
    let first_fine_day = days.keys().next().copied();

    // 1. Months: the part of each month before the first day with a day total.
    if let Some(m) = arrays.m.as_deref() {
        if let Some(first) = m_start(m, today) {
            let mut month = first;
            for &total in m {
                if month > today {
                    break;
                }
                let next = next_month(month);
                let coarse_end = first_fine_day.map_or(next, |f| f.min(next));
                if coarse_end > month {
                    let fine: f64 = days.range(month..next).map(|(_, v)| v).sum();
                    let slots: Vec<i64> = month
                        .iter_days()
                        .take_while(|d| *d < coarse_end && *d <= today)
                        .map(|d| midnight(tz, d))
                        .collect();
                    let (a, b) = (midnight(tz, month), end_of(coarse_end));
                    let current = today < coarse_end;
                    fit(&mut out, a, b, total - fine, &slots, current, now_hour);
                }
                month = next;
            }
        }
    }

    // 2. Days: 2h slots for yesterday/today, day totals for the rest.
    if let Some(d) = arrays.d.as_deref().filter(|d| d.len() == 24) {
        for (k, day) in [today - Duration::days(1), today].into_iter().enumerate() {
            let (a, b) = (midnight(tz, day), end_of(day + Duration::days(1)));
            for v in out.range_mut(a..b) {
                *v.1 = 0.0;
            }
            for (slot, &v) in d[k * 12..(k + 1) * 12].iter().enumerate() {
                let h0 = local_hour(tz, day, 2 * slot as u32);
                let h1 = h0 + HOUR;
                if h0 > now_hour || v <= 0.0 {
                    continue;
                }
                if h1 > now_hour {
                    *out.entry(h0).or_default() += v;
                } else {
                    *out.entry(h0).or_default() += v / 2.0;
                    *out.entry(h1).or_default() += v / 2.0;
                }
            }
        }
    }
    for (&day, &total) in &days {
        let next = day + Duration::days(1);
        let (a, b) = (midnight(tz, day), end_of(next));
        let slots: Vec<i64> = (a..b).step_by(HOUR as usize).collect();
        fit(&mut out, a, b, total, &slots, day == today, now_hour);
    }
    out
}

/// Make the consumption in `[a, b)` equal `total`, disturbing as little as
/// possible: keep it if it already matches; spread `total` evenly over `slots`
/// if the range is empty; put growth of the current period on the hours since
/// the last consumption; otherwise rescale the existing hours.
fn fit(out: &mut Hourly, a: i64, b: i64, total: f64, slots: &[i64], current: bool, now_hour: i64) {
    if b <= a {
        return;
    }
    let total = total.max(0.0);
    let have: f64 = out.range(a..b).map(|(_, v)| v).sum();
    if (total - have).abs() <= EPS_TOTAL {
        return;
    }
    if have <= EPS_TOTAL {
        for v in out.range_mut(a..b) {
            *v.1 = 0.0;
        }
        if total > 0.0 && !slots.is_empty() {
            let each = total / slots.len() as f64;
            for &s in slots {
                *out.entry(s).or_default() += each;
            }
        }
        return;
    }
    if current && total > have {
        let last = out
            .range(a..b)
            .rev()
            .find(|(_, v)| **v > EPS_TOTAL)
            .map(|(k, _)| *k)
            .unwrap_or(a);
        let from = (last + HOUR).min(now_hour).max(a);
        let to = now_hour.min(b - HOUR);
        let hours: Vec<i64> = (from..=to.max(from)).step_by(HOUR as usize).collect();
        let each = (total - have) / hours.len() as f64;
        for h in hours {
            *out.entry(h).or_default() += each;
        }
        return;
    }
    let f = total / have;
    for v in out.range_mut(a..b) {
        *v.1 *= f;
    }
}

/// Running total just before `ts`: what HA's `sum` should read there.
pub fn total_before(desired: &Hourly, stored: &Stored, ts: i64) -> f64 {
    stored.baseline + desired.range(stored.start..ts).map(|(_, v)| v).sum::<f64>()
}

/// Hour-wise sum of several meters' consumption (the total meter).
pub fn sum_hourly(parts: &[&Hourly]) -> Hourly {
    let mut out = Hourly::new();
    for part in parts {
        for (&k, &v) in part.iter() {
            *out.entry(k).or_default() += v;
        }
    }
    out
}

/// Rows before `before` whose running total (or state, which must equal it)
/// differs from what HA holds, or that are new and carry consumption.
/// Unchanged history is never re-imported.
pub fn rows_to_import(desired: &Hourly, stored: &Stored, before: i64) -> Vec<Row> {
    let mut rows = Vec::new();
    let mut cum = stored.baseline;
    for (&start, &v) in desired.range(stored.start..before.max(stored.start)) {
        cum += v;
        let sum = round4(cum);
        let needed = match stored.sums.get(&start) {
            Some(&have) => {
                (have - sum).abs() > EPS_SUM
                    || stored
                        .states
                        .get(&start)
                        .is_none_or(|s| (s - sum).abs() > EPS_SUM)
            }
            None => v > 1e-9,
        };
        if needed {
            rows.push(Row { start, sum });
        }
    }
    rows
}

/// HA's state after importing `rows`.
pub fn apply(stored: &mut Stored, rows: &[Row]) {
    for r in rows {
        stored.sums.insert(r.start, r.sum);
        stored.states.insert(r.start, r.sum);
    }
}

fn round4(x: f64) -> f64 {
    (x * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Timelike;

    const TZ: Tz = chrono_tz::Europe::Berlin;

    /// Live data of one indoor unit, fetched Sun 2026-12-06 09:37 CET.
    fn karla() -> Arrays {
        Arrays {
            m: Some(vec![
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 18.6, 178.8, 245.5, 235.7, //
                205.1, 166.9, 121.6, 69.7, 44.4, 6.7, 0.0, 0.0, 0.0, 20.5, 163.3, 22.1,
            ]),
            w: Some(vec![
                7.6, 6.0, 5.5, 7.4, 7.5, 7.8, 7.3, 6.2, 6.4, 3.4, 3.3, 3.6, 3.9, 1.5,
            ]),
            d: Some(vec![
                0.3, 0.4, 0.4, 0.0, 0.5, 0.4, 0.2, 0.4, 0.3, 0.4, 0.3, 0.3, //
                0.3, 0.3, 0.4, 0.4, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
            ]),
        }
    }

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        TZ.with_ymd_and_hms(y, mo, d, h, mi, 0)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn total(h: &Hourly, from: DateTime<Utc>, to: DateTime<Utc>) -> f64 {
        let s: f64 = h
            .range(from.timestamp()..to.timestamp())
            .map(|(_, v)| v)
            .sum();
        (s * 1000.0).round() / 1000.0
    }

    fn fresh(arrays: &Arrays, now: DateTime<Utc>) -> (Hourly, Stored) {
        let stored = Stored {
            start: window_start(arrays, TZ, now),
            ..Default::default()
        };
        (plan(arrays, &stored.changes(), TZ, now), stored)
    }

    #[test]
    fn reproduces_app_totals_at_every_level() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let (h, _) = fresh(&a, now);

        // Year view: monthly totals.
        let m = a.m.as_ref().unwrap();
        for (i, &want) in m.iter().enumerate() {
            let (y, mo) = (2025 + i as i32 / 12, i as u32 % 12 + 1);
            let next = if mo == 12 {
                at(y + 1, 1, 1, 0, 0)
            } else {
                at(y, mo + 1, 1, 0, 0)
            };
            assert_eq!(total(&h, at(y, mo, 1, 0, 0), next), want, "month {y}-{mo}");
        }
        let year: f64 = m[12..].iter().sum();
        let year_ha = total(&h, at(2026, 1, 1, 0, 0), at(2027, 1, 1, 0, 0));
        assert!((year_ha - year).abs() < 1e-6, "{year_ha} != {year}");

        // Week view: daily totals, Mon 2026-11-23 .. Sun 2026-12-06.
        let w = a.w.as_ref().unwrap();
        for (j, &want) in w.iter().enumerate() {
            let day = NaiveDate::from_ymd_opt(2026, 11, 23).unwrap() + Duration::days(j as i64);
            let from = at(day.year(), day.month(), day.day(), 0, 0);
            assert_eq!(total(&h, from, from + Duration::days(1)), want, "day {day}");
        }

        // Day view: 2h slots, split over both hours.
        let d = a.d.as_ref().unwrap();
        for (k, &want) in d.iter().enumerate() {
            let day = 5 + k as u32 / 12;
            let from = at(2026, 12, day, 2 * (k as u32 % 12), 0);
            if from > now {
                continue;
            }
            assert_eq!(total(&h, from, from + Duration::hours(2)), want, "slot {k}");
        }
        // The running 08-10 slot sits in hours that already started.
        assert_eq!(h.get(&at(2026, 12, 6, 8, 0).timestamp()), Some(&0.05));
        assert_eq!(h.get(&at(2026, 12, 6, 9, 0).timestamp()), Some(&0.05));
    }

    #[test]
    fn never_writes_the_future() {
        let now = at(2026, 12, 6, 9, 37);
        let (h, _) = fresh(&karla(), now);
        let last = *h.keys().last().unwrap();
        assert!(last <= floor_hour(now.timestamp()));
    }

    #[test]
    fn coarse_history_is_spread_evenly_per_day() {
        let now = at(2026, 12, 6, 9, 37);
        let (h, _) = fresh(&karla(), now);
        // October 2026 (20.5 kWh) lies before the week window: 31 daily rows.
        let oct: Vec<_> = h
            .range(at(2026, 10, 1, 0, 0).timestamp()..at(2026, 11, 1, 0, 0).timestamp())
            .collect();
        assert_eq!(oct.len(), 31);
        for (&k, v) in oct {
            assert_eq!(
                Utc.timestamp_opt(k, 0).unwrap().with_timezone(&TZ).hour(),
                0
            );
            assert!((v - 20.5 / 31.0).abs() < 1e-9);
        }
    }

    #[test]
    fn second_run_imports_nothing() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let (h, mut stored) = fresh(&a, now);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        assert!(!rows.is_empty());
        apply(&mut stored, &rows);

        let again = plan(&a, &stored.changes(), TZ, now);
        assert!(rows_to_import(&again, &stored, i64::MAX).is_empty());
        // Also a bit later with unchanged cloud data.
        let later = at(2026, 12, 6, 9, 55);
        let again = plan(&a, &stored.changes(), TZ, later);
        assert!(rows_to_import(&again, &stored, i64::MAX).is_empty());
    }

    #[test]
    fn realtime_growth_updates_only_recent_rows() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let (h, mut stored) = fresh(&a, now);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        apply(&mut stored, &rows);

        let mut b = a.clone();
        b.d.as_mut().unwrap()[16] += 0.3; // 08-10 slot
        b.w.as_mut().unwrap()[13] += 0.3;
        b.m.as_mut().unwrap()[23] += 0.3;
        let later = at(2026, 12, 6, 9, 50);
        let h2 = plan(&b, &stored.changes(), TZ, later);
        let rows = rows_to_import(&h2, &stored, i64::MAX);
        let since = at(2026, 12, 6, 8, 0).timestamp();
        assert!(
            !rows.is_empty() && rows.iter().all(|r| r.start >= since),
            "{rows:?}"
        );
        assert_eq!(
            total(&h2, at(2026, 12, 1, 0, 0), at(2027, 1, 1, 0, 0)),
            22.4
        );
    }

    #[test]
    fn two_hour_detail_survives_leaving_the_d_window() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let (h, mut stored) = fresh(&a, now);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        apply(&mut stored, &rows);
        let sat_0h = at(2026, 12, 5, 0, 0).timestamp();
        let before = stored.changes()[&sat_0h];

        // Tue 2026-12-08: Saturday has left `d`; only its day total (3.9) is
        // in `w`, which now runs Mon 11-30 .. Sun 12-13.
        let old = a.w.clone().unwrap();
        let mut w = vec![0.0; 14];
        w[..7].copy_from_slice(&old[7..]);
        w[7] = 4.0; // Monday
        let b = Arrays {
            w: Some(w),
            d: Some(vec![0.0; 24]),
            ..a.clone()
        };
        let tue = at(2026, 12, 8, 0, 30);
        let h2 = plan(&b, &stored.changes(), TZ, tue);
        assert_eq!(h2[&sat_0h], before, "2h-derived hour kept");
        assert_eq!(
            total(&h2, at(2026, 12, 5, 0, 0), at(2026, 12, 6, 0, 0)),
            3.9
        );
    }

    #[test]
    fn month_only_series_grows_in_real_time() {
        // Outdoor unit: monthly data only.
        let mut m = vec![0.0; 24];
        m[21] = 185.4;
        m[22] = 586.7;
        m[23] = 131.6;
        let a = Arrays {
            m: Some(m),
            w: None,
            d: None,
        };
        let now = at(2026, 12, 6, 9, 37);
        let (h, mut stored) = fresh(&a, now);
        // Backfill: the 6 elapsed days of December share the month so far.
        let dec: Vec<_> = h.range(at(2026, 12, 1, 0, 0).timestamp()..).collect();
        assert_eq!(dec.len(), 6);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        apply(&mut stored, &rows);

        // +1.2 kWh an hour later lands in the hours since the last data.
        let mut b = a.clone();
        b.m.as_mut().unwrap()[23] += 1.2;
        let later = at(2026, 12, 6, 10, 5);
        let h2 = plan(&b, &stored.changes(), TZ, later);
        let rows = rows_to_import(&h2, &stored, i64::MAX);
        assert!(rows
            .iter()
            .all(|r| r.start >= at(2026, 12, 6, 1, 0).timestamp()));
        assert_eq!(
            total(&h2, at(2026, 12, 1, 0, 0), at(2027, 1, 1, 0, 0)),
            132.8
        );
        // Earlier days untouched.
        assert!((h2[&at(2026, 12, 2, 0, 0).timestamp()] - 131.6 / 6.0).abs() < 1e-3);
    }

    #[test]
    fn lifetime_meter_rows_only_grow() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let (h, stored) = fresh(&a, now);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        assert!(rows.windows(2).all(|w| w[1].sum >= w[0].sum));
        // Running total at the end of 2025 = the app's 2025 total.
        let end_2025 = at(2026, 1, 1, 0, 0).timestamp();
        let last_2025 = rows.iter().rfind(|r| r.start < end_2025).unwrap();
        let total_2025: f64 = a.m.as_ref().unwrap()[..12].iter().sum();
        assert!((last_2025.sum - total_2025).abs() < 1e-3);
        // Latest value = everything the cloud reported.
        let all: f64 = a.m.as_ref().unwrap().iter().sum();
        assert!((rows.last().unwrap().sum - all).abs() < 1e-3);
    }

    #[test]
    fn total_meter_is_the_hourly_sum() {
        let now = at(2026, 12, 6, 9, 37);
        let heat = karla();
        let mut cool = karla();
        cool.m.as_mut().unwrap().iter_mut().for_each(|v| *v /= 10.0);
        cool.w.as_mut().unwrap().iter_mut().for_each(|v| *v /= 10.0);
        cool.d.as_mut().unwrap().iter_mut().for_each(|v| *v /= 10.0);
        let (h, _) = fresh(&heat, now);
        let (c, _) = fresh(&cool, now);
        let t = sum_hourly(&[&h, &c]);
        let total = |x: &Hourly| x.values().sum::<f64>();
        assert!((total(&t) - total(&h) - total(&c)).abs() < 1e-9);
    }

    #[test]
    fn rows_stop_before_the_live_boundary() {
        let now = at(2026, 12, 6, 9, 37);
        let (h, stored) = fresh(&karla(), now);
        let boundary = at(2026, 12, 6, 8, 0).timestamp();
        let rows = rows_to_import(&h, &stored, boundary);
        assert!(rows.iter().all(|r| r.start < boundary));
        assert!(rows.iter().any(|r| r.start == boundary - HOUR));
    }

    #[test]
    fn history_before_the_window_is_kept() {
        let now = at(2026, 12, 6, 9, 37);
        let a = karla();
        let start = window_start(&a, TZ, now);
        assert_eq!(start, at(2025, 1, 1, 0, 0).timestamp());
        // HA already has 100 kWh from 2024: the new rows continue from there.
        let stored = Stored {
            start,
            baseline: 100.0,
            ..Default::default()
        };
        let h = plan(&a, &stored.changes(), TZ, now);
        let rows = rows_to_import(&h, &stored, i64::MAX);
        let all: f64 = a.m.as_ref().unwrap().iter().sum();
        assert!((rows.last().unwrap().sum - (100.0 + all)).abs() < 1e-6);
    }
}
