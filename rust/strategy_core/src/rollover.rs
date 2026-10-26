//! Ordered eligibility checks for one fresh, bounded continuation of a pullback.

use crate::CoreError;
use crate::lifecycle::timestamp_us;
use serde_json::{Value, json};
use std::collections::HashSet;

/// A rollover spans exactly one additional four-hour signal period.
const FOUR_HOURS_US: i64 = 14_400_000_000;
/// Confirmed 15-minute pivots need one subsequent closed candle.
const BAR_MS: i64 = 900_000;
const STRATEGY: &str = "2.11.0";
const TIMING: &str = "timing-v3";
static NULL: Value = Value::Null;
type Check = Result<(), String>;

/// Borrowed boundary record; domain values are parsed only when their guard runs.
/// This preserves the Python reference's first-failure ordering on partial data.
#[derive(Debug, Clone, Copy)]
struct Record<'a>(&'a Value);

impl<'a> Record<'a> {
    fn field(self, key: &str) -> &'a Value {
        self.0.get(key).unwrap_or(&NULL)
    }
    fn nested(self, key: &str) -> Self {
        Self(self.field(key))
    }
    fn required(self, key: &str) -> Result<&'a Value, String> {
        self.0.get(key).ok_or_else(|| format!("'{key}'"))
    }
    fn text(self, key: &str) -> Result<&'a str, String> {
        self.required(key)?
            .as_str()
            .ok_or_else(|| format!("invalid string: {key}"))
    }
    fn time(self, key: &str) -> Result<i64, String> {
        timestamp_us(self.text(key)?).map_err(|error| error.to_string())
    }
    fn is(self, key: &str, expected: &str) -> bool {
        self.field(key).as_str() == Some(expected)
    }
    fn is_true(self, key: &str) -> bool {
        self.field(key) == &Value::Bool(true)
    }
    fn truthy(self, key: &str) -> bool {
        truthy(self.field(key))
    }
}

#[derive(Debug)]
struct ParentInput<'a> {
    parent: Record<'a>,
    child: Record<'a>,
    row: Record<'a>,
    previous: Record<'a>,
    current: Record<'a>,
    now_us: i64,
    expected_parent_plan_id: &'a Value,
    parent_zone_revision_valid: bool,
}

impl<'a> TryFrom<&'a Value> for ParentInput<'a> {
    type Error = String;

    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        let record = Record(value);
        Ok(Self {
            parent: Record(record.required("parent")?),
            child: Record(record.required("child")?),
            row: Record(record.required("row")?),
            previous: Record(record.required("previous")?),
            current: Record(record.required("current")?),
            now_us: record.time("now")?,
            expected_parent_plan_id: record.field("expected_parent_plan_id"),
            parent_zone_revision_valid: record.is_true("parent_zone_revision_valid"),
        })
    }
}

#[derive(Debug)]
struct Pivot {
    price: f64,
    confirmed_at_ms: i64,
    bar_close_ms: i64,
}

#[derive(Debug)]
struct Geometry {
    stop: f64,
    support_low: f64,
    support_high: f64,
    entry_low: f64,
    entry_high: f64,
}

fn require(condition: bool, reason: &str) -> Check {
    if condition {
        Ok(())
    } else {
        Err(reason.into())
    }
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|value| value != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

fn number(value: &Value) -> Option<f64> {
    let parsed = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|value| value.is_finite())
}

fn positive(value: &Value) -> bool {
    number(value).is_some_and(|value| value > 0.0)
}

fn strict_number(value: &Value) -> Result<f64, String> {
    value
        .as_f64()
        .filter(|value| value.is_finite())
        .ok_or_else(|| "invalid numeric price".into())
}

fn integer(value: &Value) -> Result<i64, String> {
    match value {
        Value::Bool(value) => Ok(i64::from(*value)),
        Value::String(value) => value.trim().parse().map_err(|_| "invalid integer".into()),
        Value::Number(value) => {
            if let Some(integer) = value.as_i64() {
                return Ok(integer);
            }
            let number = value.as_f64().ok_or_else(|| "invalid integer".to_owned())?;
            // Rust's float cast saturates; reject those inputs explicitly.
            if !number.is_finite() || !(-(2.0_f64).powi(63)..(2.0_f64).powi(63)).contains(&number) {
                return Err("integer outside supported range".into());
            }
            Ok(number.trunc() as i64)
        }
        _ => Err("invalid integer".into()),
    }
}

fn equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => left.as_f64() == right.as_f64(),
        (Value::Bool(left), Value::Number(right)) | (Value::Number(right), Value::Bool(left)) => {
            right.as_f64() == Some(f64::from(u8::from(*left)))
        }
        _ => left == right,
    }
}

fn candidate_id(candidate: Record<'_>, signal: &str) -> Result<String, String> {
    let symbol = candidate.text("symbol")?;
    let origin = candidate
        .0
        .get("signal_origin")
        .map_or("strength", |value| value.as_str().unwrap_or("None"));
    Ok(format!("{symbol}:{signal}:{origin}"))
}

fn fresh(row: Record<'_>, child: Record<'_>, signal: &str) -> Check {
    require(
        row.is("signal_bar_close_utc", signal),
        "FRESH_ROW_SOURCE_MISMATCH",
    )?;
    require(
        row.is_true("long_candidate")
            && row.is_true("daily_uptrend")
            && row.is_true("four_hour_uptrend")
            && row.is_true("quality_contract_risk_pass")
            && matches!(
                row.field("execution_state").as_str(),
                Some("normal" | "caution")
            ),
        "FRESH_REAPPROVAL_REQUIRED",
    )?;
    let rank = if row.truthy("strength_rank") {
        integer(row.field("strength_rank"))?
    } else {
        999_999
    };
    require(
        (1..=50).contains(&rank) && !row.is_true("execution_ready"),
        "FRESH_REAPPROVAL_REQUIRED",
    )?;
    require(
        child.is("status", "PENDING")
            && !child.is_true("execution_ready")
            && !child.truthy("first_ready_utc")
            && !child.truthy("rollover"),
        "CHILD_NOT_FRESH_PENDING",
    )?;
    require(
        [
            "risk_budget_usdt",
            "base_notional_cap_usdt",
            "recommended_notional_usdt",
        ]
        .iter()
        .all(|key| positive(child.field(key))),
        "FRESH_BUDGET_REQUIRED",
    )?;
    let plan = child.nested("timing_plan");
    require(
        plan.is("timing_version", TIMING)
            && plan.is("entry_mode", "PULLBACK")
            && plan.is_true("prepared_pullback"),
        "FRESH_PULLBACK_REQUIRED",
    )?;
    let life = child.nested("lifecycle");
    require(
        life.is("entry_mode", "PULLBACK")
            && life.is("entry_state", "WAIT")
            && life.is("signal_state", "WATCH")
            && life.is("order_state", "NOT_SUBMITTED"),
        "CHILD_LIFECYCLE_INVALID",
    )
}

fn check_parent(input: &ParentInput<'_>) -> Check {
    let ParentInput {
        parent,
        child,
        row,
        previous,
        current,
        now_us,
        ..
    } = *input;
    let old_signal = previous.text("signal_bar_close_utc")?;
    let new_signal = current.text("signal_bar_close_utc")?;
    let old_time = previous.time("signal_bar_close_utc")?;
    let new_time = current.time("signal_bar_close_utc")?;
    require(
        equal(parent.field("symbol"), child.field("symbol")),
        "SYMBOL_MISMATCH",
    )?;
    require(
        parent.is("signal_bar_close_utc", old_signal)
            && child.is("signal_bar_close_utc", new_signal)
            && parent.is("candidate_id", &candidate_id(parent, old_signal)?)
            && child.is("candidate_id", &candidate_id(child, new_signal)?),
        "CANDIDATE_SOURCE_MISMATCH",
    )?;
    require(
        !parent.truthy("rollover") && !parent.truthy("rollover_count"),
        "ROLLOVER_LIMIT_REACHED",
    )?;
    require(!parent.truthy("first_ready_utc"), "PARENT_ALREADY_READY")?;
    require(
        matches!(parent.field("status").as_str(), Some("PENDING" | "EXPIRED"))
            && !parent.is_true("execution_ready"),
        "PARENT_NOT_WAITING",
    )?;
    require(
        parent.time("expires_utc")? == new_time
            && child.time("expires_utc")? == old_time + 2 * FOUR_HOURS_US,
        "EXPIRY_BOUNDARY_MISMATCH",
    )?;
    require(
        (new_time..=now_us).contains(&child.time("armed_utc")?),
        "CHILD_ARM_TIME_INVALID",
    )?;
    fresh(row, child, new_signal)?;
    let plan = parent.nested("timing_plan");
    let progress = parent.nested("timing_trigger");
    let life = parent.nested("lifecycle");
    require(
        plan.is("timing_version", TIMING)
            && plan.is("entry_mode", "PULLBACK")
            && plan.is_true("prepared_pullback"),
        "PARENT_PULLBACK_REQUIRED",
    )?;
    require(
        progress.is("version", TIMING)
            && progress.is("mode", "PULLBACK")
            && matches!(
                progress.field("progress_stage").as_str(),
                Some("waiting_breakout" | "waiting_retest" | "confirmed")
            ),
        "CONFIRMED_PIVOT_REQUIRED",
    )?;
    let expected_signal_id = format!(
        "{}:{}",
        parent.text("candidate_id")?,
        previous
            .nested("strategy_versions")
            .text("strategy_config_hash")?
    );
    require(
        life.is("entry_mode", "PULLBACK")
            && life.is("strategy_version", STRATEGY)
            && equal(life.field("symbol"), parent.field("symbol"))
            && life.is("order_state", "NOT_SUBMITTED")
            && life.is("signal_id", &expected_signal_id)
            && life.time("expires_at")? == new_time
            && life.time("as_of_timestamp")? <= now_us
            && [
                "reference_price",
                "breakout_level",
                "atr_at_signal",
                "invalidation_price",
            ]
            .iter()
            .all(|key| positive(life.field(key))),
        "PARENT_LIFECYCLE_INVALID",
    )?;
    if parent.is("status", "EXPIRED") || life.is("signal_state", "EXPIRED") {
        require(
            life.is("signal_state", "EXPIRED")
                && life.is("entry_state", "MISSED")
                && life.is("decision_reason", "TTL_EXPIRED")
                && (new_time..=now_us).contains(&life.time("as_of_timestamp")?),
            "NON_CLOCK_TERMINAL",
        )?;
    } else {
        require(
            matches!(
                life.field("signal_state").as_str(),
                Some("WATCH" | "ACTIVE")
            ) && life.is("entry_state", "WAIT"),
            "PARENT_NOT_WAITING",
        )?;
    }
    let start = integer(plan.required("timing_start_ms")?)?;
    require(
        old_time as f64 / 1000.0 <= start as f64 && (start as f64) < new_time as f64 / 1000.0,
        "ORIGINAL_START_INVALID",
    )?;
    require(
        parent.time("armed_utc")? / 1000 == start,
        "ORIGINAL_START_MISMATCH",
    )?;
    require(!plan.truthy("rollover_pivot"), "ROLLOVER_LIMIT_REACHED")?;
    require(
        [
            "confirmed_pivot",
            "pivot_confirmed_at_ms",
            "pivot_bar_close_ms",
        ]
        .iter()
        .all(|key| positive(progress.field(key))),
        "PIVOT_EVIDENCE_MISSING",
    )?;
    let pivot = Pivot {
        price: strict_number(progress.field("confirmed_pivot"))?,
        confirmed_at_ms: integer(progress.field("pivot_confirmed_at_ms"))?,
        bar_close_ms: integer(progress.field("pivot_bar_close_ms"))?,
    };
    require(
        pivot.bar_close_ms.checked_add(BAR_MS) == Some(pivot.confirmed_at_ms)
            && start <= pivot.bar_close_ms
            && pivot.bar_close_ms < pivot.confirmed_at_ms
            && pivot.confirmed_at_ms as f64 <= new_time as f64 / 1000.0,
        "PIVOT_TIME_INVALID",
    )?;
    let support = parent.nested("support_zone");
    let stop = parent.field("initial_stop");
    let atr = parent.field("atr14");
    require(
        [
            stop,
            atr,
            support.field("low"),
            support.field("high"),
            parent.field("entry_zone_low"),
            parent.field("entry_zone_high"),
        ]
        .iter()
        .all(|value| positive(value)),
        "PRICE_ANCHOR_MISSING",
    )?;
    let geometry = Geometry {
        stop: strict_number(stop)?,
        support_low: strict_number(support.field("low"))?,
        support_high: strict_number(support.field("high"))?,
        entry_low: strict_number(parent.field("entry_zone_low"))?,
        entry_high: strict_number(parent.field("entry_zone_high"))?,
    };
    require(
        equal(stop, plan.field("initial_stop"))
            && equal(stop, life.field("invalidation_price"))
            && equal(atr, plan.field("atr14"))
            && equal(atr, life.field("atr_at_signal"))
            && equal(support.field("low"), plan.field("entry_zone_low"))
            && equal(support.field("high"), plan.field("entry_zone_high"))
            && 0.0 < geometry.stop
            && geometry.stop < geometry.support_low
            && geometry.support_low <= geometry.support_high
            && geometry.stop < geometry.entry_low
            && geometry.entry_low <= geometry.entry_high
            && geometry.stop < pivot.price,
        "PRICE_ANCHOR_MISMATCH",
    )?;
    require(
        equal(
            parent.field("futures_tick_size"),
            plan.field("futures_tick_size"),
        ) && equal(
            parent.field("futures_tick_size"),
            child.field("futures_tick_size"),
        ) && positive(plan.field("futures_tick_size")),
        "TICK_SIZE_CHANGED",
    )?;
    require(
        equal(parent.field("plan_id"), input.expected_parent_plan_id),
        "PARENT_PLAN_ID_MISMATCH",
    )?;
    require(
        positive(row.field("signal_low_4h"))
            && positive(row.field("close"))
            && number(row.field("signal_low_4h")).is_some_and(|low| {
                geometry.stop < low && number(row.field("close")).is_some_and(|close| low <= close)
            }),
        "NEW_4H_STOP_CHECK_FAILED",
    )?;
    if parent.truthy("entry_zone_revision") {
        require(
            input.parent_zone_revision_valid,
            "PARENT_RETEST_ZONE_INVALID",
        )
    } else {
        require(
            progress.is("progress_stage", "waiting_breakout")
                && equal(parent.field("entry_zone_low"), support.field("low"))
                && equal(parent.field("entry_zone_high"), support.field("high")),
            "PARENT_RETEST_ZONE_MISSING",
        )
    }
}

fn unique_symbols(records: &Value) -> Result<usize, String> {
    let records = records
        .as_array()
        .ok_or_else(|| "invalid candidate list".to_owned())?;
    let mut symbols = HashSet::with_capacity(records.len());
    for record in records {
        symbols.insert(Record(record).text("symbol")?);
    }
    Ok(symbols.len())
}

fn check_envelope(payload: &Value) -> Check {
    let input = Record(payload);
    let previous = input.nested("previous");
    require(previous.0.is_object(), "PREVIOUS_PUBLICATION_MISSING")?;
    let current = input.nested("current");
    let old_versions = Record(previous.required("strategy_versions")?);
    let new_versions = Record(current.required("strategy_versions")?);
    require(
        old_versions.is("strategy_version", STRATEGY)
            && new_versions.is("strategy_version", STRATEGY)
            && ["strategy_config_hash", "code_version"].iter().all(|key| {
                old_versions.truthy(key) && equal(old_versions.field(key), new_versions.field(key))
            }),
        "VERSION_OR_CONFIG_MISMATCH",
    )?;
    require(
        previous.truthy("execution_id")
            && current.truthy("execution_id")
            && !equal(
                previous.field("execution_id"),
                current.field("execution_id"),
            ),
        "EXECUTION_LINEAGE_INVALID",
    )?;
    let old = previous.time("signal_bar_close_utc")?;
    let fresh = current.time("signal_bar_close_utc")?;
    require(
        fresh.checked_sub(old) == Some(FOUR_HOURS_US),
        "NOT_IMMEDIATE_NEXT_4H",
    )?;
    let now = input.time("now")?;
    require(
        (fresh..old + 2 * FOUR_HOURS_US).contains(&now),
        "ROLLOVER_WINDOW_CLOSED",
    )?;
    require(
        previous.time("expires_utc")? == fresh
            && current.time("expires_utc")? == old + 2 * FOUR_HOURS_US,
        "EXPIRY_BOUNDARY_MISMATCH",
    )?;
    for records in [
        previous.required("candidates")?,
        input.required("rows")?,
        current.required("candidates")?,
    ] {
        let count = records
            .as_array()
            .ok_or_else(|| "invalid candidate list".to_owned())?
            .len();
        require(
            unique_symbols(records)? == count,
            "DUPLICATE_SYMBOL_LINEAGE",
        )?;
    }
    Ok(())
}

/// Check parent or publication eligibility while preserving first failure reasons.
///
/// # Errors
/// Unknown operations return an error; invalid eligibility returns an explicit denial.
pub(crate) fn dispatch(op: &str, payload: &Value) -> Result<Value, CoreError> {
    let result = match op {
        "check_parent" => ParentInput::try_from(payload).and_then(|input| check_parent(&input)),
        "check_envelope" => check_envelope(payload),
        _ => return Err(CoreError::new(format!("unknown rollover operation: {op}"))),
    };
    Ok(match result {
        Ok(()) => json!({"allowed": true, "reason": null}),
        Err(reason) => json!({"allowed": false, "reason": reason}),
    })
}
