//! Pure signal transitions retaining the Python lifecycle's ordering and timestamps.

use crate::CoreError;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum SignalState {
    #[default]
    Watch,
    Active,
    Expired,
    Invalidated,
    Closed,
}

impl SignalState {
    fn is_terminal(self) -> bool {
        matches!(self, Self::Expired | Self::Invalidated | Self::Closed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum EntryState {
    #[default]
    Wait,
    Ready,
    Entered,
    Missed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum EntryMode {
    Breakout,
    #[default]
    Pullback,
    Reclaim,
}

impl EntryMode {
    fn label(self) -> &'static str {
        match self {
            Self::Breakout => "BREAKOUT",
            Self::Pullback => "PULLBACK",
            Self::Reclaim => "RECLAIM",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderState {
    NotSubmitted,
    Submitted,
    PartiallyFilled,
    Filled,
    CancelledRemainder,
    Missed,
    Closed,
}

impl OrderState {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "NOT_SUBMITTED" => Some(Self::NotSubmitted),
            "SUBMITTED" => Some(Self::Submitted),
            "PARTIALLY_FILLED" => Some(Self::PartiallyFilled),
            "FILLED" => Some(Self::Filled),
            "CANCELLED_REMAINDER" => Some(Self::CancelledRemainder),
            "MISSED" => Some(Self::Missed),
            "CLOSED" => Some(Self::Closed),
            _ => None,
        }
    }

    fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::NotSubmitted, Self::Submitted | Self::Missed)
                | (
                    Self::Submitted,
                    Self::PartiallyFilled | Self::Filled | Self::Missed
                )
                | (
                    Self::PartiallyFilled,
                    Self::PartiallyFilled | Self::Filled | Self::CancelledRemainder
                )
                | (Self::Filled | Self::CancelledRemainder, Self::Closed)
        )
    }
}

fn normal() -> String {
    "NORMAL".into()
}
fn created() -> String {
    "CREATED".into()
}
fn not_submitted() -> String {
    "NOT_SUBMITTED".into()
}
fn schema_version() -> i64 {
    2
}

#[derive(Debug, Deserialize, Serialize)]
struct Signal {
    signal_id: String,
    strategy_version: String,
    symbol: String,
    created_at: String,
    as_of_timestamp: String,
    expires_at: String,
    reference_price: f64,
    breakout_level: f64,
    atr_at_signal: f64,
    entry_zone_low: f64,
    entry_zone_high: f64,
    invalidation_price: f64,
    #[serde(default)]
    entry_mode: EntryMode,
    #[serde(default)]
    signal_state: SignalState,
    #[serde(default)]
    entry_state: EntryState,
    #[serde(default = "normal")]
    price_condition: String,
    #[serde(default)]
    current_price: Option<f64>,
    #[serde(default)]
    extension_in_atr: Option<f64>,
    #[serde(default = "created")]
    decision_reason: String,
    // Unknown legacy order labels remain unchanged during ordinary decisions.
    #[serde(default = "not_submitted")]
    order_state: String,
    #[serde(default = "schema_version")]
    schema_version: i64,
}

impl Signal {
    fn validate(&self) -> Result<(), CoreError> {
        let prices = [
            self.reference_price,
            self.breakout_level,
            self.atr_at_signal,
            self.entry_zone_low,
            self.entry_zone_high,
            self.invalidation_price,
        ];
        if prices
            .iter()
            .any(|price| !price.is_finite() || *price <= 0.0)
        {
            return Err(CoreError::new(
                "signal requires positive finite price/ATR inputs",
            ));
        }
        if !(self.invalidation_price < self.entry_zone_low
            && self.entry_zone_low <= self.entry_zone_high)
        {
            return Err(CoreError::new("invalid signal zone/stop ordering"));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ObservationPrice {
    Number(f64),
    NonFiniteToken(String),
}

impl ObservationPrice {
    fn value(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            // The checked JSON boundary encodes non-finite Python floats as
            // tokens, so invalid prices retain the established domain error.
            Self::NonFiniteToken(token) => {
                token.parse::<f64>().ok().filter(|value| !value.is_finite())
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct Input {
    signal: Signal,
    at: String,
    at_us: i64,
    #[serde(default)]
    price: Option<ObservationPrice>,
    #[serde(default)]
    confirmed: bool,
    #[serde(default)]
    execution_checks_pass: bool,
    #[serde(default = "default_extension")]
    max_extension_atr: f64,
    #[serde(default)]
    order_state: Option<String>,
    #[serde(default = "simulated")]
    simulated: bool,
}

fn default_extension() -> f64 {
    1.5
}
fn simulated() -> bool {
    true
}

/// Parse the persisted ISO timestamp, treating a missing offset as UTC.
pub(crate) fn timestamp_us(value: &str) -> Result<i64, CoreError> {
    if let Ok(time) = DateTime::parse_from_rfc3339(value) {
        return Ok(time.timestamp_micros());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(time) = NaiveDateTime::parse_from_str(value, format) {
            return Ok(time.and_utc().timestamp_micros());
        }
    }
    if let Some(time) = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
    {
        return Ok(time.and_utc().timestamp_micros());
    }
    Err(CoreError::new(format!("invalid ISO timestamp: {value}")))
}

fn expire(input: &mut Input) -> Result<(), CoreError> {
    let signal = &mut input.signal;
    if signal.entry_state == EntryState::Entered || signal.signal_state.is_terminal() {
        return Ok(());
    }
    if input.at_us >= timestamp_us(&signal.expires_at)? {
        signal.as_of_timestamp.clone_from(&input.at);
        signal.signal_state = SignalState::Expired;
        signal.entry_state = EntryState::Missed;
        signal.decision_reason = "TTL_EXPIRED".into();
    }
    Ok(())
}

fn decide(input: &mut Input) -> Result<(), CoreError> {
    let price = input
        .price
        .as_ref()
        .and_then(ObservationPrice::value)
        .filter(|price| price.is_finite() && *price > 0.0)
        .ok_or_else(|| CoreError::new("invalid observation price"))?;
    let signal = &mut input.signal;
    if input.at_us <= timestamp_us(&signal.as_of_timestamp)? || signal.signal_state.is_terminal() {
        return Ok(());
    }
    let extension = (price - signal.reference_price) / signal.atr_at_signal;
    if !extension.is_finite() {
        // serde_json would otherwise replace an overflowed f64 with null,
        // silently changing the meaning of the persisted audit observation.
        return Err(CoreError::new("NONFINITE_LIFECYCLE_RESULT"));
    }
    signal.as_of_timestamp.clone_from(&input.at);
    signal.current_price = Some(price);
    signal.extension_in_atr = Some(extension);
    if signal.entry_state == EntryState::Entered {
        return Ok(());
    }
    if price <= signal.invalidation_price {
        signal.signal_state = SignalState::Invalidated;
        signal.entry_state = EntryState::Missed;
        signal.decision_reason = "INVALIDATION_PRICE_BREACHED".into();
        return Ok(());
    }
    if input.at_us >= timestamp_us(&signal.expires_at)? {
        signal.signal_state = SignalState::Expired;
        signal.entry_state = EntryState::Missed;
        signal.decision_reason = "TTL_EXPIRED".into();
        return Ok(());
    }
    let extended = extension > input.max_extension_atr;
    let in_zone = signal.entry_zone_low <= price && price <= signal.entry_zone_high;
    let activated = signal.signal_state == SignalState::Active || input.confirmed;
    let mode_ok = if signal.entry_mode == EntryMode::Breakout {
        price >= signal.breakout_level
    } else {
        in_zone
    };
    let ready = activated
        && in_zone
        && mode_ok
        && input.confirmed
        && input.execution_checks_pass
        && !extended;
    signal.signal_state = if activated {
        SignalState::Active
    } else {
        SignalState::Watch
    };
    signal.entry_state = if ready {
        EntryState::Ready
    } else {
        EntryState::Wait
    };
    signal.price_condition = if extended {
        "EXTENDED"
    } else if in_zone {
        signal.entry_mode.label()
    } else {
        "NORMAL"
    }
    .into();
    signal.decision_reason = if ready {
        "CONFIRMED_AND_EXECUTABLE"
    } else if extended {
        "PRICE_EXTENDED"
    } else if !in_zone {
        "WAIT_ENTRY_ZONE"
    } else if !mode_ok {
        "WAIT_BREAKOUT_LEVEL"
    } else if !input.confirmed {
        "WAIT_15M_CONFIRMATION"
    } else {
        "EXECUTION_CHECK_FAILED"
    }
    .into();
    Ok(())
}

fn execution_receipt(input: &mut Input) -> Result<(), CoreError> {
    let signal = &mut input.signal;
    if input.at_us < timestamp_us(&signal.as_of_timestamp)? {
        return Err(CoreError::new("out-of-order execution receipt"));
    }
    let target = input
        .order_state
        .as_deref()
        .ok_or_else(|| CoreError::new("invalid execution transition"))?;
    let (Some(previous), Some(next)) = (
        OrderState::parse(&signal.order_state),
        OrderState::parse(target),
    ) else {
        return Err(CoreError::new("invalid execution transition"));
    };
    if !previous.can_transition_to(next) {
        return Err(CoreError::new("invalid execution transition"));
    }
    if previous == OrderState::NotSubmitted
        && next == OrderState::Submitted
        && signal.entry_state != EntryState::Ready
    {
        return Err(CoreError::new("submission requires READY"));
    }
    if matches!(
        next,
        OrderState::PartiallyFilled | OrderState::Filled | OrderState::CancelledRemainder
    ) {
        signal.entry_state = EntryState::Entered;
    } else if next == OrderState::Missed {
        signal.entry_state = EntryState::Missed;
    }
    if next == OrderState::Closed {
        signal.signal_state = SignalState::Closed;
    }
    signal.as_of_timestamp.clone_from(&input.at);
    signal.order_state = target.into();
    signal.decision_reason = format!(
        "{}{target}",
        if input.simulated {
            "SIMULATED_"
        } else {
            "EXCHANGE_"
        }
    );
    Ok(())
}

/// Execute one lifecycle operation without I/O or clock access.
///
/// # Errors
/// Returns an error for malformed signals, timestamps, or forbidden receipts.
pub(crate) fn dispatch(op: &str, payload: &Value) -> Result<Value, CoreError> {
    let mut input: Input = serde_json::from_value(payload.clone())
        .map_err(|error| CoreError::new(format!("invalid lifecycle payload: {error}")))?;
    input.signal.validate()?;
    match op {
        "expire" => expire(&mut input)?,
        "decide" => decide(&mut input)?,
        "execution_receipt" => execution_receipt(&mut input)?,
        _ => return Err(CoreError::new(format!("unknown lifecycle operation: {op}"))),
    }
    serde_json::to_value(input.signal).map_err(|error| CoreError::new(error.to_string()))
}
