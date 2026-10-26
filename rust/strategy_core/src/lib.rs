//! Pure strategy kernels behind a versioned JSON boundary.
//!
//! Market acquisition, canonical evidence hashes, persistence and notifications
//! remain in Python. No operation in this crate submits an order or performs I/O.

use serde_json::{Value, json};
use std::fmt;

mod execution;
mod lifecycle;
mod rollover;
mod timing;

/// Version of the implementation, independent of the unchanged strategy rules.
pub const ENGINE_VERSION: &str = "rust-core-0.1.0";
/// Version of the Python/native request and response contract.
pub const PROTOCOL_VERSION: &str = "strategy-core-v1";

/// An invalid request or a domain validation failure.
#[derive(Debug, thiserror::Error)]
pub struct CoreError {
    message: String,
}

impl CoreError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for CoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Evaluate one pure operation and return its versioned JSON response.
///
/// # Errors
/// Returns an error for malformed JSON, unsupported operations or a rejected
/// domain input. The Python boundary maps domain errors to existing exceptions.
pub fn evaluate(request: &str) -> Result<String, CoreError> {
    let request: Value = serde_json::from_str(request)
        .map_err(|error| CoreError::new(format!("INVALID_CORE_REQUEST: {error}")))?;
    let op = request
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::new("CORE_OPERATION_MISSING"))?;
    let payload = request
        .get("payload")
        .ok_or_else(|| CoreError::new("CORE_PAYLOAD_MISSING"))?;
    let result = match op {
        "timing_trigger" => timing::trigger(payload),
        "lifecycle_expire" => lifecycle::dispatch("expire", payload),
        "lifecycle_decide" => lifecycle::dispatch("decide", payload),
        "lifecycle_receipt" => lifecycle::dispatch("execution_receipt", payload),
        "rollover_check_parent" => rollover::dispatch("check_parent", payload),
        "rollover_check_envelope" => rollover::dispatch("check_envelope", payload),
        "quantity_fill" | "risk_size" | "round_quantity" | "retest_zone" | "margin_safety" => {
            execution::dispatch(op, payload)
        }
        _ => Err(CoreError::new("UNSUPPORTED_CORE_OPERATION")),
    }?;
    serde_json::to_string(&json!({"protocol": PROTOCOL_VERSION, "result": result}))
        .map_err(|error| CoreError::new(format!("INVALID_CORE_RESPONSE: {error}")))
}

#[cfg(feature = "extension-module")]
#[pyo3::pyfunction]
fn evaluate_json(request: &str) -> pyo3::PyResult<String> {
    evaluate(request).map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))
}

#[cfg(feature = "extension-module")]
#[pyo3::pymodule]
fn _strategy_core(module: &pyo3::Bound<'_, pyo3::types::PyModule>) -> pyo3::PyResult<()> {
    use pyo3::types::PyModuleMethods;
    module.add_function(pyo3::wrap_pyfunction!(evaluate_json, module)?)?;
    module.add("ENGINE_VERSION", ENGINE_VERSION)?;
    module.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::evaluate;

    #[test]
    fn malformed_or_unknown_requests_are_errors() {
        assert!(evaluate("not json").is_err());
        assert!(evaluate(r#"{"op":"unknown","payload":{}}"#).is_err());
    }
}
