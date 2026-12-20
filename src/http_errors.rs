//! One JSON envelope for broker failures and HTTP request rejections.
use crate::Problem;
use axum::{
    Json,
    body::to_bytes,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

pub(crate) struct ApiError(pub(crate) anyhow::Error);

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        Self(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, _, data) = error_body(&self.0);
        (status, Json(data)).into_response()
    }
}

pub(crate) fn error_body(error: &anyhow::Error) -> (StatusCode, &'static str, Value) {
    let (status, code) = match error.downcast_ref::<Problem>() {
        Some(Problem::Gap { earliest }) => {
            return (
                StatusCode::GONE,
                "gap",
                json!({"code":"cursor_gap","error":error.to_string(),"earliest_event_id":earliest}),
            );
        }
        Some(Problem::Invalid(_)) => (StatusCode::BAD_REQUEST, "invalid_argument"),
        Some(Problem::Conflict(_)) => (StatusCode::CONFLICT, "conflict"),
        Some(Problem::StaleLease(_)) => (StatusCode::CONFLICT, "stale_lease"),
        Some(Problem::FeedbackPending) => (StatusCode::CONFLICT, "feedback_pending"),
        Some(Problem::Capacity) => (StatusCode::SERVICE_UNAVAILABLE, "disk_capacity"),
        Some(Problem::BridgeQuota) => (StatusCode::TOO_MANY_REQUESTS, "bridge_quota"),
        Some(Problem::ServiceQuota) => (StatusCode::TOO_MANY_REQUESTS, "service_quota"),
        Some(Problem::Missing) => (StatusCode::NOT_FOUND, "not_found"),
        None => {
            eprintln!("broker error: {error:#}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "error",
                json!({"code":"storage_failure","error":"broker storage failure"}),
            );
        }
    };
    let message = if status == StatusCode::NOT_FOUND {
        "not found".to_owned()
    } else {
        error.to_string()
    };
    (status, "error", json!({"code":code,"error":message}))
}

// Axum can reject a request before the handler runs, e.g. for malformed JSON,
// path parameters and query strings. Only buffer plain text rejection bodies.
// Preserve headers such as Allow and leave streams and JSON responses alone.
pub(crate) async fn normalize_rejection(response: Response) -> Response {
    if !response.status().is_client_error()
        || response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|value| !value.as_bytes().starts_with(b"text/plain"))
    {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let code = match parts.status {
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::METHOD_NOT_ALLOWED => "method_not_allowed",
        StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
        StatusCode::UNSUPPORTED_MEDIA_TYPE => "unsupported_media_type",
        StatusCode::UNPROCESSABLE_ENTITY => {
            parts.status = StatusCode::BAD_REQUEST;
            "invalid_argument"
        }
        _ => "invalid_argument",
    };
    let text = to_bytes(body, 4096).await.unwrap_or_default();
    let message = if text.is_empty() {
        parts
            .status
            .canonical_reason()
            .unwrap_or("request rejected")
    } else {
        std::str::from_utf8(&text).unwrap_or("request rejected")
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.remove(header::CONTENT_TYPE);
    (parts, Json(json!({"code":code,"error":message}))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_distinguish_recovery_actions() {
        for (problem, expected_status, code) in [
            (Problem::Invalid("input".into()), 400, "invalid_argument"),
            (Problem::Missing, 404, "not_found"),
            (Problem::Conflict("collision".into()), 409, "conflict"),
            (Problem::StaleLease("expired"), 409, "stale_lease"),
            (Problem::FeedbackPending, 409, "feedback_pending"),
            (Problem::Capacity, 503, "disk_capacity"),
            (Problem::ServiceQuota, 429, "service_quota"),
        ] {
            let (status, kind, data) = error_body(&problem.into());
            assert_eq!(status, expected_status);
            assert_eq!(kind, "error");
            assert_eq!(data["code"], code);
            assert!(data["error"].is_string());
        }
        let (status, kind, data) = error_body(&Problem::Gap { earliest: None }.into());
        assert_eq!(status, 410);
        assert_eq!(kind, "gap");
        assert_eq!(data["code"], "cursor_gap");
        assert_eq!(data.get("earliest_event_id"), Some(&Value::Null));
        let (status, _, data) = error_body(&anyhow::anyhow!("private storage details"));
        assert_eq!(status, 500);
        assert_eq!(
            data,
            json!({"code":"storage_failure","error":"broker storage failure"})
        );
    }

    #[tokio::test]
    async fn rejections_keep_http_headers_and_bound_the_error_message() -> anyhow::Result<()> {
        let rejection = (
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, "GET")],
            "x".repeat(4097),
        )
            .into_response();
        let response = normalize_rejection(rejection).await;
        assert_eq!(response.status(), 405);
        assert_eq!(response.headers()[header::ALLOW], "GET");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), 512).await?;
        assert_eq!(
            serde_json::from_slice::<Value>(&body)?,
            json!({"code":"method_not_allowed","error":"Method Not Allowed"})
        );
        Ok(())
    }
}
