//! Replay timing-v3 confirmations without changing the Python strategy's decisions.

use serde::Serialize;
use serde_json::{Map, Value};

use crate::CoreError;

/// Closed fifteen-minute intervals and the original four-bar confirmation limit.
const BAR_MS: i64 = 900_000;
const WINDOW_MS: i64 = 4 * BAR_MS;
const RETEST_ATR_FRACTION: f64 = 0.15;
const VERSION: &str = "timing-v3";
// Durable receipts are converted to Python datetime values by the caller.
// Reject unrepresentable epochs instead of approving an unusable confirmation.
const MIN_TIMESTAMP_MS: i64 = -62_135_596_800_000;
const MAX_TIMESTAMP_MS: i64 = 253_402_300_799_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Mode {
    Pullback,
    Breakout,
}

impl Mode {
    fn parse(value: &Value) -> Option<Self> {
        match value.as_str()? {
            "PULLBACK" => Some(Self::Pullback),
            "BREAKOUT" => Some(Self::Breakout),
            _ => None,
        }
    }

    fn preparation_key(self) -> &'static str {
        match self {
            Self::Pullback => "prepared_pullback",
            Self::Breakout => "prepared_breakout",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Progress {
    WaitingTouch,
    WaitingPivot,
    WaitingBreakout,
    WaitingRetest,
    Confirmed,
    ConfirmationExpired,
    ConfirmationReset,
    Invalidated,
}

#[derive(Debug, Clone, Copy)]
struct Candle {
    opened: i64,
    ended: i64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

#[derive(Debug)]
struct RawCandle<'a> {
    opened: i64,
    ended: i64,
    values: &'a [Value],
}

#[derive(Debug)]
struct Market {
    bars: Vec<Candle>,
    start: i64,
    stop: f64,
    atr: f64,
}

#[derive(Debug, Clone, Copy)]
struct RetainedPivot {
    /// Python validates numeric strings, but float == string remains false.
    comparable_price: Option<f64>,
    confirmed: i64,
    pivot_close: i64,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct ConfirmationEvent {
    version: &'static str,
    mode: Mode,
    event_close_ms: i64,
    trigger_price: f64,
    breakout_bar_close_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    touch_bar_close_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pivot_bar_close_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pivot_confirmed_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmed_pivot: Option<f64>,
}

#[derive(Debug, Serialize)]
struct TriggerResult {
    version: &'static str,
    mode: Value,
    ready: bool,
    reason: &'static str,
    trigger_price: Option<f64>,
    progress_stage: Progress,
    confirmed_pivot: Option<f64>,
    pivot_confirmed_at_ms: Option<i64>,
    pivot_bar_close_ms: Option<i64>,
    touch_bar_close_ms: Option<i64>,
    breakout_bar_close_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    validation_bar_close_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    latest_validation_close: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmation_event: Option<ConfirmationEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmation_event_close_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmation_expires_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retest_bar_close_ms: Option<i64>,
}

impl TriggerResult {
    fn new(mode: &Value) -> Self {
        Self {
            version: VERSION,
            mode: mode.clone(),
            ready: false,
            reason: "WAIT_PREPARATION",
            trigger_price: None,
            progress_stage: Progress::WaitingTouch,
            confirmed_pivot: None,
            pivot_confirmed_at_ms: None,
            pivot_bar_close_ms: None,
            touch_bar_close_ms: None,
            breakout_bar_close_ms: None,
            validation_bar_close_ms: None,
            latest_validation_close: None,
            confirmation_event: None,
            confirmation_event_close_ms: None,
            confirmation_expires_ms: None,
            retest_bar_close_ms: None,
        }
    }

    fn finish(self) -> Result<Value, CoreError> {
        serde_json::to_value(self).map_err(|error| CoreError::new(error.to_string()))
    }

    fn event(&self, mode: Mode, ended: i64) -> Result<ConfirmationEvent, CoreError> {
        let trigger_price = self
            .trigger_price
            .ok_or_else(|| CoreError::new("confirmation has no trigger price"))?;
        let breakout_bar_close_ms = self
            .breakout_bar_close_ms
            .ok_or_else(|| CoreError::new("confirmation has no breakout timestamp"))?;
        Ok(ConfirmationEvent {
            version: VERSION,
            mode,
            event_close_ms: ended,
            trigger_price,
            breakout_bar_close_ms,
            touch_bar_close_ms: self.touch_bar_close_ms,
            pivot_bar_close_ms: self.pivot_bar_close_ms,
            pivot_confirmed_at_ms: self.pivot_confirmed_at_ms,
            confirmed_pivot: self.confirmed_pivot,
        })
    }
}

/// Preserve Python's JSON-compatible float coercions at the input boundary.
fn python_float(value: &Value) -> Option<f64> {
    match value {
        Value::Number(value) => value.as_f64(),
        Value::Bool(value) => Some(f64::from(u8::from(*value))),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}

fn finite_number(value: &Value) -> Option<f64> {
    python_float(value).filter(|number| number.is_finite())
}

fn python_int(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            let value = number.as_f64()?;
            // Casting is safe only within i64's representable half-open range.
            (value.is_finite()
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&value))
            .then(|| value.trunc() as i64)
        }),
        Value::Bool(value) => Some(i64::from(*value)),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}

fn timestamp(value: &Value) -> Option<i64> {
    python_int(value).filter(|value| (MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(value))
}

fn integer_instance(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) if number.is_i64() || number.is_u64() => number.as_i64(),
        Value::Bool(value) => Some(i64::from(*value)),
        _ => None,
    }
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64() != Some(0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

fn field<'a>(object: &'a Map<String, Value>, name: &str) -> &'a Value {
    object.get(name).unwrap_or(&Value::Null)
}

fn raw_candles(candles: &Value, now: i64) -> Result<Vec<RawCandle<'_>>, &'static str> {
    let rows = candles.as_array().ok_or("INVALID_15M_BAR")?;
    let mut bars = Vec::with_capacity(rows.len());
    for row in rows {
        let values = match row {
            Value::Array(values) if values.len() < 7 => continue,
            Value::Array(values) => values,
            Value::Object(value) if value.len() < 7 => continue,
            Value::String(value) if value.chars().count() < 7 => continue,
            _ => return Err("INVALID_15M_BAR"),
        };
        let ended = timestamp(&values[6]).ok_or("INVALID_15M_BAR")?;
        if ended >= now {
            continue;
        }
        let opened = timestamp(&values[0]).ok_or("INVALID_15M_BAR")?;
        bars.push(RawCandle {
            opened,
            ended,
            values,
        });
    }
    bars.sort_by_key(|bar| bar.opened);
    Ok(bars)
}

fn market(plan: &Map<String, Value>, candles: &Value, now: i64) -> Result<Market, &'static str> {
    let raw = raw_candles(candles, now)?;
    let Some(latest) = raw.last() else {
        return Err("WAIT_FRESH_15M");
    };
    if raw.len() < 3 || i128::from(now) - i128::from(latest.ended) > i128::from(BAR_MS) {
        return Err("WAIT_FRESH_15M");
    }
    let mut bars = Vec::with_capacity(raw.len());
    for bar in raw {
        let open = finite_number(&bar.values[1]).ok_or("INVALID_15M_BAR")?;
        let high = finite_number(&bar.values[2]).ok_or("INVALID_15M_BAR")?;
        let low = finite_number(&bar.values[3]).ok_or("INVALID_15M_BAR")?;
        let close = finite_number(&bar.values[4]).ok_or("INVALID_15M_BAR")?;
        let volume = finite_number(&bar.values[5]).ok_or("INVALID_15M_BAR")?;
        if bar.opened.rem_euclid(BAR_MS) != 0
            || bar.opened.checked_add(BAR_MS - 1) != Some(bar.ended)
            || !(0.0 < low && low <= open.min(close) && open.max(close) <= high)
            || volume < 0.0
        {
            return Err("INVALID_15M_BAR");
        }
        bars.push(Candle {
            opened: bar.opened,
            ended: bar.ended,
            high,
            low,
            close,
            volume,
        });
    }
    if bars
        .windows(2)
        .any(|pair| pair[0].opened.checked_add(BAR_MS) != Some(pair[1].opened))
    {
        return Err("MISSING_15M_BAR");
    }
    let start = timestamp(field(plan, "timing_start_ms")).ok_or("INVALID_15M_BAR")?;
    let required = plan
        .get("required_history_start_ms")
        .map_or(Some(start), timestamp)
        .ok_or("INVALID_15M_BAR")?
        .min(start);
    let floor = i128::from(required).div_euclid(i128::from(BAR_MS)) * i128::from(BAR_MS);
    let ceil = (i128::from(start) + i128::from(BAR_MS) - 1).div_euclid(i128::from(BAR_MS))
        * i128::from(BAR_MS);
    if bars
        .first()
        .is_some_and(|bar| i128::from(bar.opened) > floor)
        || bars
            .iter()
            .find(|bar| bar.opened >= start)
            .is_some_and(|bar| i128::from(bar.opened) != ceil)
    {
        return Err("INCOMPLETE_TIMING_HISTORY");
    }
    let stop = python_float(field(plan, "initial_stop")).ok_or("INVALID_15M_BAR")?;
    let atr = python_float(field(plan, "atr14")).ok_or("INVALID_15M_BAR")?;
    if !stop.is_finite() || !atr.is_finite() || stop <= 0.0 || atr <= 0.0 {
        return Err("INVALID_TIMING_PLAN");
    }
    Ok(Market {
        bars,
        start,
        stop,
        atr,
    })
}

fn retained_pivot(value: &Value) -> Result<Option<RetainedPivot>, &'static str> {
    if value.is_null() {
        return Ok(None);
    }
    let object = value.as_object().ok_or("ROLLOVER_PIVOT_UNVERIFIED")?;
    let price = field(object, "price");
    finite_number(price).ok_or("ROLLOVER_PIVOT_UNVERIFIED")?;
    let confirmed = integer_instance(field(object, "confirmed_at_ms"))
        .filter(|value| (MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(value))
        .ok_or("ROLLOVER_PIVOT_UNVERIFIED")?;
    let pivot_close = integer_instance(field(object, "pivot_bar_close_ms"))
        .filter(|value| (MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(value))
        .ok_or("ROLLOVER_PIVOT_UNVERIFIED")?;
    if pivot_close.checked_add(BAR_MS) != Some(confirmed) {
        return Err("ROLLOVER_PIVOT_UNVERIFIED");
    }
    let comparable_price = if price.is_string() {
        None
    } else {
        finite_number(price)
    };
    Ok(Some(RetainedPivot {
        comparable_price,
        confirmed,
        pivot_close,
    }))
}

/// Python 3.12's compensated float sum preserves exact threshold decisions.
fn python_sum(values: impl Iterator<Item = f64>) -> f64 {
    let mut total = 0.0_f64;
    let mut correction = 0.0_f64;
    for value in values {
        let next = total + value;
        correction += if total.abs() >= value.abs() {
            (total - next) + value
        } else {
            (value - next) + total
        };
        total = next;
    }
    if correction != 0.0 && correction.is_finite() {
        total + correction
    } else {
        total
    }
}

#[derive(Debug, Default)]
struct ConfirmationState {
    active: Option<ConfirmationEvent>,
    last: Option<ConfirmationEvent>,
}

impl ConfirmationState {
    fn expired_at(&self, ended: i64) -> bool {
        self.active.is_some_and(|event| {
            i128::from(ended) >= i128::from(event.event_close_ms) + i128::from(WINDOW_MS)
        })
    }

    fn confirm(&mut self, event: ConfirmationEvent) {
        self.active = Some(event);
        self.last = Some(event);
    }
}

fn breakout(
    market: &Market,
    level: f64,
    first: usize,
    output: &mut TriggerResult,
) -> Result<ConfirmationState, CoreError> {
    let mut state = ConfirmationState::default();
    for index in first..market.bars.len() {
        let bar = market.bars[index];
        if state.active.is_some() && bar.close < level {
            state.active = None;
        }
        let baseline =
            python_sum(market.bars[index - 20..index].iter().map(|bar| bar.volume)) / 20.0;
        let crossed = market.bars[index - 1].close <= level && level < bar.close;
        if crossed
            && baseline > 0.0
            && bar.volume >= 1.5 * baseline
            && (state.active.is_none() || state.expired_at(bar.ended))
        {
            output.breakout_bar_close_ms = Some(bar.ended);
            state.confirm(output.event(Mode::Breakout, bar.ended)?);
        }
    }
    Ok(state)
}

fn pullback(
    plan: &Map<String, Value>,
    market: &Market,
    first: usize,
    output: &mut TriggerResult,
) -> Result<Option<ConfirmationState>, CoreError> {
    let retained = match retained_pivot(field(plan, "rollover_pivot")) {
        Ok(value) => value,
        Err(reason) => {
            output.reason = reason;
            return Ok(None);
        }
    };
    let mut retained_seen = retained.is_none();
    let active = &market.bars[first..];
    let mut state = ConfirmationState::default();
    let mut touched = None;
    let mut pivot = None;
    let mut broken = None;
    let mut previous_retest = false;
    output.reason = "WAIT_PULLBACK_ZONE";
    for (index, bar) in active.iter().enumerate() {
        if touched.is_none() {
            let high = python_float(field(plan, "entry_zone_high"))
                .ok_or_else(|| CoreError::new("invalid entry_zone_high"))?;
            if bar.low <= high {
                let low = python_float(field(plan, "entry_zone_low"))
                    .ok_or_else(|| CoreError::new("invalid entry_zone_low"))?;
                if bar.high >= low {
                    touched = Some(index);
                    output.touch_bar_close_ms = Some(bar.ended);
                    output.progress_stage = Progress::WaitingPivot;
                    output.reason = "WAIT_PULLBACK_PIVOT_BREAK";
                }
            }
        }
        let Some(touch_index) = touched else {
            continue;
        };
        if let Some(level) = broken {
            let qualifies =
                bar.low <= level + RETEST_ATR_FRACTION * market.atr && bar.close >= level;
            if state.active.is_some() && bar.close < level {
                state.active = None;
            }
            if qualifies
                && !previous_retest
                && (state.active.is_none() || state.expired_at(bar.ended))
            {
                state.confirm(output.event(Mode::Pullback, bar.ended)?);
            }
            previous_retest = qualifies;
            continue;
        }
        if index >= 2
            && index > touch_index
            && active[index - 1].high > active[index - 2].high.max(bar.high)
        {
            let candidate = active[index - 1].high;
            if retained.is_none_or(|retained| bar.ended <= retained.confirmed) {
                pivot = Some(candidate);
                output.confirmed_pivot = Some(candidate);
                output.pivot_bar_close_ms = Some(active[index - 1].ended);
                output.pivot_confirmed_at_ms = Some(bar.ended);
                output.trigger_price = Some(candidate);
                output.progress_stage = Progress::WaitingBreakout;
            }
            if let Some(retained) = retained.filter(|retained| bar.ended == retained.confirmed) {
                retained_seen = retained.comparable_price == Some(candidate)
                    && active[index - 1].ended == retained.pivot_close;
            }
        }
        if let Some(level) = pivot.filter(|level| bar.close > *level) {
            broken = Some(level);
            output.trigger_price = Some(level);
            output.breakout_bar_close_ms = Some(bar.ended);
            output.progress_stage = Progress::WaitingRetest;
            output.reason = "WAIT_RETEST_AFTER_PIVOT_BREAK";
        }
    }
    if !retained_seen {
        output.reason = "ROLLOVER_PIVOT_UNVERIFIED";
        return Ok(None);
    }
    Ok(Some(state))
}

/// Evaluate a v3 trigger; Python supplies canonical plan and event hashes.
///
/// # Errors
/// Returns a typed error for invalid envelope fields or malformed pullback zone
/// inputs that also raise outside the reference implementation's data guard.
pub(crate) fn trigger(payload: &Value) -> Result<Value, CoreError> {
    let plan = payload
        .get("plan")
        .and_then(Value::as_object)
        .ok_or_else(|| CoreError::new("timing plan must be an object"))?;
    let mode_value = payload.get("mode").unwrap_or(&Value::Null);
    let mut output = TriggerResult::new(mode_value);
    let Some(mode) = Mode::parse(mode_value).filter(|_| mode_value == field(plan, "entry_mode"))
    else {
        output.reason = "TIMING_MODE_MISMATCH";
        return output.finish();
    };
    if !truthy(field(plan, mode.preparation_key())) {
        return output.finish();
    }
    let now = payload
        .get("now_ms")
        .and_then(timestamp)
        .ok_or_else(|| CoreError::new("invalid timing observation timestamp"))?;
    let market = match market(plan, payload.get("candles").unwrap_or(&Value::Null), now) {
        Ok(value) => value,
        Err(reason) => {
            output.reason = reason;
            return output.finish();
        }
    };
    let latest = market
        .bars
        .last()
        .ok_or_else(|| CoreError::new("validated market has no bars"))?;
    output.validation_bar_close_ms = Some(latest.ended);
    output.latest_validation_close = Some(latest.close);
    if market
        .bars
        .iter()
        .any(|bar| bar.ended >= market.start && bar.low <= market.stop)
    {
        output.reason = "STRUCTURE_INVALIDATED";
        output.progress_stage = Progress::Invalidated;
        return output.finish();
    }
    let Some(first) = market
        .bars
        .iter()
        .position(|bar| bar.opened >= market.start)
    else {
        output.reason = "WAIT_FRESH_15M";
        return output.finish();
    };
    let state = match mode {
        Mode::Breakout => {
            let Some(level) =
                finite_number(field(plan, "box_top")).filter(|level| *level > market.stop)
            else {
                output.reason = "INVALID_TIMING_PLAN";
                return output.finish();
            };
            output.trigger_price = Some(level);
            output.progress_stage = Progress::WaitingBreakout;
            output.reason = "WAIT_BOX_BREAKOUT";
            if first < 20 {
                output.reason = "INCOMPLETE_TIMING_HISTORY";
                return output.finish();
            }
            breakout(&market, level, first, &mut output)?
        }
        Mode::Pullback => {
            let Some(state) = pullback(plan, &market, first, &mut output)? else {
                return output.finish();
            };
            state
        }
    };
    if let Some(event) = state.last {
        output.confirmation_event = Some(event);
        output.confirmation_event_close_ms = Some(event.event_close_ms);
        output.confirmation_expires_ms = Some(
            event
                .event_close_ms
                .checked_add(WINDOW_MS)
                .filter(|value| *value <= MAX_TIMESTAMP_MS)
                .ok_or_else(|| CoreError::new("confirmation timestamp out of range"))?,
        );
        if mode == Mode::Pullback {
            output.retest_bar_close_ms = Some(event.event_close_ms);
        }
        if state.active.is_none() {
            output.reason = "TIMING_CONFIRMATION_RESET";
            output.progress_stage = Progress::ConfirmationReset;
        } else if i128::from(now) >= i128::from(event.event_close_ms) + i128::from(WINDOW_MS)
            || i128::from(latest.ended) - i128::from(event.event_close_ms) >= i128::from(WINDOW_MS)
        {
            output.reason = "TIMING_CONFIRMATION_EXPIRED";
            output.progress_stage = Progress::ConfirmationExpired;
        } else {
            output.ready = true;
            output.progress_stage = Progress::Confirmed;
            output.reason = match mode {
                Mode::Breakout => "BOX_BREAKOUT_VOLUME_CONFIRMED",
                Mode::Pullback => "PULLBACK_RETEST_CONFIRMED",
            };
        }
    }
    output.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn breakout_input() -> Value {
        let bars: Vec<_> = (-20..=0)
            .map(|index| {
                let start = 1_800_000_000_000_i64 + index * BAR_MS;
                if index == 0 {
                    json!([start, 100.0, 103.0, 99.5, 102.5, 20.0, start + BAR_MS - 1])
                } else {
                    json!([start, 99.5, 100.0, 99.0, 99.5, 10.0, start + BAR_MS - 1])
                }
            })
            .collect();
        json!({"plan":{"entry_mode":"BREAKOUT","prepared_breakout":true,"timing_start_ms":1_800_000_000_000_i64,
            "initial_stop":90.0,"atr14":4.0,"box_top":100.0}, "candles":bars,
            "now_ms":1_800_000_000_000_i64+BAR_MS+20_000,"mode":"BREAKOUT"})
    }

    #[test]
    fn confirmation_omits_only_the_python_hashes() {
        let result = trigger(&breakout_input()).expect("valid synthetic market");
        assert_eq!(result["ready"], true);
        assert_eq!(
            result["confirmation_event"]["event_close_ms"],
            1_800_000_000_000_i64 + BAR_MS - 1
        );
        assert!(result.get("confirmation_id").is_none());
        assert!(result["confirmation_event"].get("plan_anchor").is_none());
        assert!(result["confirmation_event"].get("event_id").is_none());
    }

    #[test]
    fn an_inflight_arming_bar_breach_cannot_disappear() {
        let mut input = breakout_input();
        input["plan"]["timing_start_ms"] = json!(1_800_000_000_000_i64 + 120_000);
        input["candles"][20][3] = json!(89.0);
        let result = trigger(&input).expect("valid JSON input");
        assert_eq!(result["reason"], "STRUCTURE_INVALIDATED");
        assert_eq!(result["ready"], false);
    }

    #[test]
    fn compensated_sum_retains_small_positive_terms() {
        assert_eq!(python_sum([1.0e16, 1.0, 1.0].into_iter()), 1.0e16 + 2.0);
    }

    fn assert_rejected(input: &Value) {
        // A panic is a test failure; both domain refusal forms are fail-closed.
        if let Ok(result) = trigger(input) {
            assert_eq!(result["ready"], false);
        }
    }

    #[test]
    fn extreme_integer_timestamp_fields_cannot_become_ready() {
        for value in [i64::MIN, i64::MAX] {
            let mut input = breakout_input();
            input["now_ms"] = json!(value);
            assert_rejected(&input);
            for key in ["timing_start_ms", "required_history_start_ms"] {
                let mut input = breakout_input();
                input["plan"][key] = json!(value);
                assert_rejected(&input);
            }
            for column in [0, 6] {
                let mut input = breakout_input();
                input["candles"][0][column] = json!(value);
                assert_rejected(&input);
            }
        }
    }

    #[test]
    fn coherent_but_unrepresentable_epoch_history_is_rejected() {
        for origin in [
            (i64::MIN / BAR_MS + 21) * BAR_MS,
            (i64::MAX / BAR_MS - 2) * BAR_MS,
        ] {
            let mut input = breakout_input();
            input["plan"]["timing_start_ms"] = json!(origin);
            input["now_ms"] = json!(origin + BAR_MS + 20_000);
            for (index, bar) in input["candles"]
                .as_array_mut()
                .expect("synthetic bars")
                .iter_mut()
                .enumerate()
            {
                let opened = origin + (index as i64 - 20) * BAR_MS;
                bar[0] = json!(opened);
                bar[6] = json!(opened + BAR_MS - 1);
            }
            assert_rejected(&input);
        }
    }
}
