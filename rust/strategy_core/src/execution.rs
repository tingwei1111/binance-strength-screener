//! Pure execution arithmetic with explicit errors and preserved Python economics.

use crate::CoreError;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use std::str::FromStr;

const DEPTH_LEVELS: usize = 5;
const MODEL_VERSION: &str = "perpetual-quantity-depth-v2";
const ROUND_TRIP_FEE_BPS: f64 = 10.0;
const MIN_STOP_SLIPPAGE_BPS: f64 = 15.0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Side {
    Buy,
    Sell,
}

impl TryFrom<&str> for Side {
    type Error = CoreError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "BUY" => Ok(Self::Buy),
            "SELL" => Ok(Self::Sell),
            _ => Err(CoreError::new("INVALID_FILL_REQUEST")),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Level {
    price: f64,
    quantity: f64,
}

#[derive(Debug)]
struct Depth {
    levels: Vec<Level>,
}

impl Depth {
    fn parse(value: &Value, side: Side) -> Result<Self, CoreError> {
        let key = match side {
            Side::Buy => "asks",
            Side::Sell => "bids",
        };
        let rows = value
            .get(key)
            .and_then(Value::as_array)
            .filter(|rows| !rows.is_empty())
            .ok_or_else(|| CoreError::new("DEPTH_MISSING"))?;
        let mut levels = Vec::with_capacity(rows.len().min(DEPTH_LEVELS));
        for row in rows.iter().take(DEPTH_LEVELS) {
            let fields = row
                .as_array()
                .filter(|row| row.len() == 2)
                .ok_or_else(|| CoreError::new("DEPTH_MALFORMED"))?;
            let price = number(&fields[0])
                .filter(|v| *v > 0.0)
                .ok_or_else(|| CoreError::new("DEPTH_MALFORMED"))?;
            let quantity = number(&fields[1])
                .filter(|v| *v > 0.0)
                .ok_or_else(|| CoreError::new("DEPTH_MALFORMED"))?;
            levels.push(Level { price, quantity });
        }
        Ok(Self { levels })
    }
}

fn number(value: &Value) -> Option<f64> {
    let result = match value {
        Value::Number(value) => value.as_f64(),
        Value::String(value) => value.trim().parse::<f64>().ok(),
        Value::Bool(value) => Some(if *value { 1.0 } else { 0.0 }),
        _ => None,
    }?;
    result.is_finite().then_some(result)
}

fn required(value: &Value, name: &str, error: &str) -> Result<f64, CoreError> {
    value
        .get(name)
        .and_then(number)
        .ok_or_else(|| CoreError::new(error))
}

fn finite_result(value: f64) -> Result<f64, CoreError> {
    value
        .is_finite()
        .then_some(value)
        .ok_or_else(|| CoreError::new("NONFINITE_EXECUTION_RESULT"))
}

fn quantity_fill(payload: &Value) -> Result<Value, CoreError> {
    let side = Side::try_from(payload.get("side").and_then(Value::as_str).unwrap_or(""))?;
    let quantity = required(payload, "quantity", "INVALID_FILL_REQUEST")?;
    if quantity <= 0.0 {
        return Err(CoreError::new("INVALID_FILL_REQUEST"));
    }
    let depth = Depth::parse(&payload["depth"], side)?;
    let mut remaining = quantity;
    let mut value = 0.0;
    for level in &depth.levels {
        let take = remaining.min(level.quantity);
        value += take * level.price;
        remaining -= take;
        // These unequal tolerances intentionally match the existing top-five VWAP.
        if remaining <= quantity * 1e-10 {
            break;
        }
    }
    if remaining > quantity * 1e-8 {
        return Err(CoreError::new("INSUFFICIENT_EXECUTABLE_DEPTH"));
    }
    let reference = depth
        .levels
        .first()
        .ok_or_else(|| CoreError::new("DEPTH_MISSING"))?
        .price;
    let fill = finite_result(value / quantity)?;
    let slippage = finite_result((fill / reference - 1.0).abs() * 10000.0)?;
    Ok(
        json!({"price":fill, "quantity":quantity, "notional":finite_result(value)?,
        "reference_price":reference, "slippage_bps":slippage,
        "model_version":MODEL_VERSION, "slippage_included":true}),
    )
}

fn risk_size(payload: &Value) -> Result<Value, CoreError> {
    let candidate = &payload["candidate"];
    let fill = required(payload, "fill_price", "INVALID_SIZE_INPUT")?;
    let slippage = required(payload, "exit_slippage_bps", "INVALID_SIZE_INPUT")?;
    let stop = candidate
        .get("initial_stop")
        .and_then(number)
        .unwrap_or(0.0);
    let budget = candidate
        .get("risk_budget_usdt")
        .and_then(number)
        .unwrap_or(0.0);
    let cap = candidate
        .get("base_notional_cap_usdt")
        .or_else(|| candidate.get("recommended_notional_usdt"))
        .and_then(number)
        .unwrap_or(0.0);
    let loss =
        fill - stop + fill * (ROUND_TRIP_FEE_BPS + MIN_STOP_SLIPPAGE_BPS.max(slippage)) / 10000.0;
    if stop <= 0.0 || fill <= stop || loss <= 0.0 || budget <= 0.0 || cap <= 0.0 {
        return Ok(json!({"base_quantity":0.0, "loss_per_unit":0.0}));
    }
    // Python owns str(base_quantity), Decimal tick input, and final round(..., 8).
    // No binary-to-decimal formatting convention is silently changed at the FFI.
    Ok(
        json!({"base_quantity":finite_result((cap / fill).min(budget / loss))?,
        "loss_per_unit":finite_result(loss)?}),
    )
}

fn decimal_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn decimal(text: &str) -> Result<Decimal, CoreError> {
    let text = text.trim();
    let parsed = Decimal::from_str(text)
        .or_else(|_| Decimal::from_scientific(text))
        .map_err(|_| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    // rust_decimal can silently round beyond scale 28. Keep such values in the
    // Python compatibility path rather than interpreting a positive tick as zero.
    if normalized_decimal(text)? != normalized_decimal(&parsed.to_string())? {
        return Err(CoreError::new("DECIMAL_RANGE_UNSUPPORTED"));
    }
    Ok(parsed)
}

fn normalized_decimal(text: &str) -> Result<(bool, String, i64), CoreError> {
    let text = text.trim();
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (coefficient, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((coefficient, exponent)) => (
            coefficient,
            exponent
                .parse::<i64>()
                .map_err(|_| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?,
        ),
        None => (unsigned, 0),
    };
    let fraction_length = coefficient
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let mut digits = coefficient
        .replace('.', "")
        .trim_start_matches('0')
        .to_owned();
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(CoreError::new("DECIMAL_RANGE_UNSUPPORTED"));
    }
    if digits.is_empty() {
        return Ok((false, String::from("0"), 0));
    }
    let fraction_length =
        i64::try_from(fraction_length).map_err(|_| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    let mut exponent = exponent
        .checked_sub(fraction_length)
        .ok_or_else(|| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    while digits.ends_with('0') {
        digits.pop();
        exponent = exponent
            .checked_add(1)
            .ok_or_else(|| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    }
    Ok((negative, digits, exponent))
}

fn context_28(value: Decimal) -> Result<Decimal, CoreError> {
    // Python's default Decimal context has 28 significant digits, half-even.
    let digits = value.mantissa().unsigned_abs().to_string().len();
    if digits <= 28 {
        return Ok(value);
    }
    let excess =
        u32::try_from(digits - 28).map_err(|_| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    let scale = value
        .scale()
        .checked_sub(excess)
        .ok_or_else(|| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?;
    Ok(value.round_dp_with_strategy(scale, RoundingStrategy::MidpointNearestEven))
}

fn checked_decimal(value: Option<Decimal>) -> Result<Decimal, CoreError> {
    context_28(value.ok_or_else(|| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))?)
}

fn rounded_to_tick(
    value: Decimal,
    tick: Decimal,
    strategy: RoundingStrategy,
) -> Result<f64, CoreError> {
    let units = checked_decimal(value.checked_div(tick))?.round_dp_with_strategy(0, strategy);
    let result = checked_decimal(units.checked_mul(tick))?;
    result
        .to_string()
        .parse::<f64>()
        .map_err(|_| CoreError::new("DECIMAL_RANGE_UNSUPPORTED"))
}

fn round_quantity(payload: &Value) -> Result<Value, CoreError> {
    let value = required(payload, "value", "INVALID_QUANTITY")?;
    let step_value = payload.get("step").unwrap_or(&Value::Null);
    let tick = decimal_text(step_value).unwrap_or_default();
    // Decimal('1e500') and Decimal('1e-500') are valid positive steps, even
    // though binary64 overflows/underflows. They require compatibility handling.
    let positive = tick.trim().parse::<f64>().is_ok()
        && normalized_decimal(&tick).is_ok_and(|(negative, digits, _)| !negative && digits != "0");
    if !positive {
        return Ok(json!(required(
            payload,
            "fallback_value",
            "QUANTITY_FALLBACK_REQUIRED"
        )?));
    }
    let raw = decimal_text(&payload["value"]).unwrap_or_else(|| value.to_string());
    let result = rounded_to_tick(decimal(&raw)?, decimal(&tick)?, RoundingStrategy::ToZero)?;
    Ok(json!(if result == 0.0 && value.is_sign_negative() {
        -0.0
    } else {
        result
    }))
}

fn milliseconds(value: &Value) -> Result<i64, CoreError> {
    let parsed = match value {
        Value::Number(value) => value.as_i64().or_else(|| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .and_then(|value| value.trunc().to_string().parse().ok())
        }),
        Value::String(value) => value.trim().parse().ok(),
        Value::Bool(value) => Some(i64::from(*value)),
        _ => None,
    };
    parsed.ok_or_else(|| CoreError::new("INVALID_RETEST_ZONE_INPUTS"))
}

fn retest_decimal(payload: &Value, name: &str, value: f64) -> Result<Decimal, CoreError> {
    let supplied = payload.get("decimal_text").and_then(|map| map.get(name));
    let text = supplied
        .and_then(decimal_text)
        .unwrap_or_else(|| value.to_string());
    if text.parse::<f64>().ok() != Some(value) {
        return Err(CoreError::new("INVALID_RETEST_ZONE_INPUTS"));
    }
    decimal(&text)
}

fn retest_zone(payload: &Value) -> Result<Value, CoreError> {
    let plan = &payload["plan"];
    let timing = &payload["timing"];
    if !matches!(
        plan["timing_version"].as_str(),
        Some("timing-v2" | "timing-v3")
    ) || plan["entry_mode"].as_str() != Some("PULLBACK")
    {
        return Ok(Value::Null);
    }
    if timing["breakout_bar_close_ms"].is_null() {
        return Ok(Value::Null);
    }
    let broken_at = milliseconds(&timing["breakout_bar_close_ms"])?;
    let start = milliseconds(&plan["timing_start_ms"])?;
    let pivot = required(timing, "trigger_price", "INVALID_RETEST_ZONE_INPUTS")?;
    let atr = required(plan, "atr14", "INVALID_RETEST_ZONE_INPUTS")?;
    let tick = required(plan, "futures_tick_size", "INVALID_RETEST_ZONE_INPUTS")?;
    if pivot <= 0.0 || atr <= 0.0 || tick <= 0.0 || broken_at < start {
        return Err(CoreError::new("INVALID_RETEST_ZONE_INPUTS"));
    }
    let lower = retest_decimal(payload, "pivot", pivot)?;
    let atr = retest_decimal(payload, "atr", atr)?;
    let tick = retest_decimal(payload, "tick", tick)?;
    let fraction = retest_decimal(payload, "fraction", 0.15)?;
    let width = checked_decimal(fraction.checked_mul(atr))?;
    let upper = checked_decimal(lower.checked_add(width))?;
    let low = rounded_to_tick(lower, tick, RoundingStrategy::ToPositiveInfinity)?;
    let high = rounded_to_tick(upper, tick, RoundingStrategy::ToNegativeInfinity)?;
    let stop = required(plan, "initial_stop", "INVALID_RETEST_ZONE_ORDERING")?;
    if !(0.0 < stop && stop < low && low <= high) {
        return Err(CoreError::new("INVALID_RETEST_ZONE_ORDERING"));
    }
    Ok(
        json!({"version":"pivot-retest-zone-v1", "breakout_bar_close_ms":broken_at,
        "trigger_price":pivot, "entry_zone_low":low, "entry_zone_high":high, "initial_stop":stop}),
    )
}

fn with_default(payload: &Value, key: &str, default: f64) -> Result<f64, CoreError> {
    match payload.get(key) {
        None => Ok(default),
        Some(value) => number(value).ok_or_else(|| CoreError::new("INVALID_MARGIN_INPUT")),
    }
}

fn margin_safety(payload: &Value) -> Result<Value, CoreError> {
    let entry = required(payload, "entry_price", "INVALID_MARGIN_INPUT")?;
    let stop = required(payload, "initial_stop", "INVALID_MARGIN_INPUT")?;
    let leverage = with_default(payload, "leverage", 1.0)?;
    let maintenance = with_default(payload, "maintenance_margin_rate", 0.005)?;
    let fee = with_default(payload, "taker_fee_rate", 0.0004)?;
    let minimum = with_default(payload, "minimum_buffer_pct", 0.5)?;
    if stop <= 0.0 || entry <= stop {
        return Err(CoreError::new(
            "initial_stop must be positive and below entry_price",
        ));
    }
    if minimum < 0.0 {
        return Err(CoreError::new("minimum_buffer_pct must be non-negative"));
    }
    if entry <= 0.0 || leverage < 1.0 {
        return Err(CoreError::new(
            "entry_price must be positive and leverage must be >= 1",
        ));
    }
    if maintenance < 0.0 || fee < 0.0 {
        return Err(CoreError::new("margin and fee rates must be non-negative"));
    }
    let liquidation = finite_result(entry * (1.0 - 1.0 / leverage + maintenance + fee))?.max(0.0);
    let buffer = finite_result((stop - liquidation) / entry * 100.0)?;
    Ok(
        json!({"assumed_leverage":leverage, "maintenance_margin_rate":maintenance,
        "taker_fee_rate":fee, "estimated_liquidation_price":liquidation,
        "liquidation_model":"isolated_long_approximation; verify exchange leverageBracket before live trading",
        "stop_to_liquidation_buffer_pct":buffer, "minimum_liquidation_buffer_pct":minimum,
        "liquidation_safe":buffer >= minimum}),
    )
}

/// Dispatch execution arithmetic without files, clocks, network calls, or panics on invalid input.
///
/// # Errors
/// Returns the existing domain error or an explicit unsupported-decimal-range error.
pub(crate) fn dispatch(op: &str, payload: &Value) -> Result<Value, CoreError> {
    match op {
        "quantity_fill" => quantity_fill(payload),
        "risk_size" => risk_size(payload),
        "round_quantity" => round_quantity(payload),
        "retest_zone" => retest_zone(payload),
        "margin_safety" => margin_safety(payload),
        _ => Err(CoreError::new(format!("UNKNOWN_EXECUTION_OPERATION:{op}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::dispatch;
    use serde_json::json;

    #[test]
    fn depth_after_five_levels_cannot_complete_a_fill() {
        let depth = json!({"asks":[[10,1],[11,1],[12,1],[13,1],[14,1],[15,100]]});
        let result = dispatch(
            "quantity_fill",
            &json!({"depth":depth,"side":"BUY","quantity":6}),
        );
        assert!(
            result.is_err(),
            "sixth level must not count as executable depth"
        );
    }

    #[test]
    fn tiny_tick_cannot_silently_round_to_zero() {
        let result = dispatch(
            "round_quantity",
            &json!({"value":"0.123","step":"1e-40","fallback_value":0.123}),
        );
        assert!(
            result.is_err(),
            "out-of-range decimal must use explicit compatibility handling"
        );
    }

    #[test]
    fn missing_budget_is_zero_risk() {
        let result = dispatch(
            "risk_size",
            &json!({"candidate":{"initial_stop":90,"base_notional_cap_usdt":1000},"fill_price":100,"exit_slippage_bps":0}),
        );
        assert_eq!(
            result.expect("valid payload returns zero size"),
            json!({"base_quantity":0.0,"loss_per_unit":0.0})
        );
    }
}
