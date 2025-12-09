//! Bearer token authentication middleware.

use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    middleware::Next,
    response::Response,
};
use constant_time_eq::constant_time_eq;
use std::sync::Arc;

/// Shared authentication state.
#[derive(Clone)]
pub struct AuthState {
    /// Expected bearer token. If None, authentication is disabled.
    pub expected_token: Option<String>,
}

impl AuthState {
    /// Create a new auth state.
    pub fn new(expected_token: Option<String>) -> Self {
        Self { expected_token }
    }

    /// Check if authentication is enabled.
    pub fn is_enabled(&self) -> bool {
        self.expected_token.is_some()
    }
}

/// Extract bearer token from Authorization header.
fn extract_bearer_token(request: &Request<Body>) -> Option<&str> {
    request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
}

/// Bearer token authentication middleware.
///
/// If no token is configured, all requests are allowed.
/// Otherwise, the Authorization header must contain "Bearer <token>".
pub async fn auth_middleware(
    State(auth_state): State<Arc<AuthState>>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    // If no token configured, allow all requests
    let Some(ref expected) = auth_state.expected_token else {
        return Ok(next.run(request).await);
    };

    // Extract bearer token from request
    let token = extract_bearer_token(&request).ok_or(StatusCode::UNAUTHORIZED)?;

    // Constant-time comparison to prevent timing attacks
    if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

/// Check if a request is authenticated (for use outside middleware).
pub fn check_auth(auth_state: &AuthState, request: &Request<Body>) -> bool {
    match &auth_state.expected_token {
        None => true, // No auth configured
        Some(expected) => {
            extract_bearer_token(request)
                .map(|token| constant_time_eq(token.as_bytes(), expected.as_bytes()))
                .unwrap_or(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::AUTHORIZATION;

    fn make_request(auth_header: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder().uri("/test");
        if let Some(header) = auth_header {
            builder = builder.header(AUTHORIZATION, header);
        }
        builder.body(Body::empty()).expect("should build request")
    }

    #[test]
    fn test_extract_bearer_token() {
        let req = make_request(Some("Bearer my-secret-token"));
        assert_eq!(extract_bearer_token(&req), Some("my-secret-token"));

        let req = make_request(Some("Basic dXNlcjpwYXNz"));
        assert_eq!(extract_bearer_token(&req), None);

        let req = make_request(None);
        assert_eq!(extract_bearer_token(&req), None);
    }

    #[test]
    fn test_auth_state_disabled() {
        let state = AuthState::new(None);
        assert!(!state.is_enabled());

        let req = make_request(None);
        assert!(check_auth(&state, &req));
    }

    #[test]
    fn test_auth_state_enabled_valid() {
        let state = AuthState::new(Some("secret".to_string()));
        assert!(state.is_enabled());

        let req = make_request(Some("Bearer secret"));
        assert!(check_auth(&state, &req));
    }

    #[test]
    fn test_auth_state_enabled_invalid() {
        let state = AuthState::new(Some("secret".to_string()));

        let req = make_request(Some("Bearer wrong"));
        assert!(!check_auth(&state, &req));

        let req = make_request(None);
        assert!(!check_auth(&state, &req));
    }
}
