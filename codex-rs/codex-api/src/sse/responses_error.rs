//! Classifies failed Responses events and their retry advice.
//! Only rate-limit codes derive retry delays from plaintext messages.

use crate::error::ApiError;
use crate::error::is_request_configuration_unavailable;
use crate::error::parse_terminal_provider_error;
use crate::responses_headers::json_headers_to_http_headers;
use codex_http_client::RetryAfter;
use codex_protocol::auth::PlanType;
use codex_protocol::error::UsageLimitReachedError;
use serde::Deserialize;
use serde_json::Value;
use std::time::Duration;

// Keep decoding unused fields: malformed values currently produce a stream error.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct Error {
    r#type: Option<String>,
    code: Option<String>,
    param: Option<String>,
    message: Option<String>,
    plan_type: Option<PlanType>,
    resets_at: Option<i64>,
    #[serde(default)]
    misalignment: Option<Value>,
}

fn retry_after_header(headers: Option<&Value>) -> Option<RetryAfter> {
    headers
        .and_then(Value::as_object)
        .and_then(|headers| RetryAfter::from_headers(&json_headers_to_http_headers(headers)))
}

/// Classifies recognized statusless error events without treating unknown notifications as failures.
pub(super) fn parse_error_event(
    error: Option<&Value>,
    headers: Option<&Value>,
) -> Option<ApiError> {
    if let Some(error) = parse_terminal_provider_error(error, /*status*/ None) {
        return Some(error);
    }
    let error = error?;
    let code = error.get("code")?.as_str()?;
    match code {
        "policy_capacity_unavailable" | "server_is_overloaded" => {
            let retry_after =
                retry_after_header(error.get("headers")).or_else(|| retry_after_header(headers));
            Some(if code == "policy_capacity_unavailable" {
                ApiError::PolicyCapacityUnavailable { retry_after }
            } else {
                ApiError::ServerOverloaded { retry_after }
            })
        }
        _ => None,
    }
}

pub(super) fn parse_failed_response(response: Option<Value>) -> ApiError {
    let error = response.as_ref().and_then(|response| response.get("error"));
    let retry_after_header = retry_after_header(error.and_then(|error| error.get("headers")));
    let decoded_error = error.and_then(|error| serde_json::from_value::<Error>(error.clone()).ok());
    if let Some(terminal_error) = parse_terminal_provider_error(error, /*status*/ None) {
        let defer_model_not_found = matches!(&terminal_error, ApiError::ModelNotFound { .. })
            && decoded_error
                .as_ref()
                .is_some_and(|error| error.r#type.as_deref() == Some("usage_limit_reached"));
        if !defer_model_not_found {
            return terminal_error;
        }
    }
    let Some(error) = decoded_error else {
        let message = "response.failed event received".to_string();
        return match retry_after_header {
            Some(_) => ApiError::Retryable {
                message,
                retry_after: retry_after_header,
            },
            None => ApiError::Stream(message),
        };
    };

    match error.code.as_deref() {
        _ if error.r#type.as_deref() == Some("usage_limit_reached") => {
            ApiError::UsageLimitReached(UsageLimitReachedError {
                plan_type: error.plan_type,
                resets_at: error
                    .resets_at
                    .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0)),
                limit_window_minutes: None,
                rate_limits: None,
                promo_message: None,
                rate_limit_reached_type: None,
            })
        }
        Some("policy_capacity_unavailable") => ApiError::PolicyCapacityUnavailable {
            retry_after: retry_after_header,
        },
        Some("server_is_overloaded") => ApiError::ServerOverloaded {
            retry_after: retry_after_header,
        },
        Some("rate_limit_exceeded" | "slow_down") => {
            // A rate limit can name a model parameter without rejecting that model.
            // Keep retry advice instead of applying the model-unavailable cooldown.
            let retry_after = retry_after_header
                .or_else(|| try_parse_retry_delay(&error).and_then(RetryAfter::from_delay));
            ApiError::RateLimitExceeded {
                message: error.message.unwrap_or_default(),
                retry_after,
            }
        }
        _ if is_request_configuration_unavailable(
            error.code.as_deref(),
            error.param.as_deref(),
        ) =>
        {
            ApiError::ModelUnavailable {
                message: error
                    .message
                    .filter(|message| !message.trim().is_empty())
                    .unwrap_or_else(|| "The selected model is unavailable.".to_string()),
            }
        }
        _ => ApiError::Retryable {
            message: error.message.unwrap_or_default(),
            retry_after: retry_after_header,
        },
    }
}

fn try_parse_retry_delay(err: &Error) -> Option<Duration> {
    let re = rate_limit_regex();
    if let Some(message) = &err.message
        && let Some(captures) = re.captures(message)
    {
        let seconds = captures.get(1);
        let unit = captures.get(2);

        if let (Some(value), Some(unit)) = (seconds, unit) {
            let value = value.as_str().parse::<f64>().ok()?;
            let unit = unit.as_str().to_ascii_lowercase();

            if unit == "s" || unit.starts_with("second") {
                return Duration::try_from_secs_f64(value).ok();
            } else if unit == "ms" {
                return Some(Duration::from_millis(value as u64));
            }
        }
    }
    None
}

fn rate_limit_regex() -> &'static regex_lite::Regex {
    static RE: std::sync::OnceLock<regex_lite::Regex> = std::sync::OnceLock::new();
    #[expect(clippy::unwrap_used)]
    RE.get_or_init(|| {
        regex_lite::Regex::new(r"(?i)try again in\s*(\d+(?:\.\d+)?)\s*(s|ms|seconds?)").unwrap()
    })
}

#[cfg(test)]
#[path = "responses_error_parser_tests.rs"]
mod tests;
