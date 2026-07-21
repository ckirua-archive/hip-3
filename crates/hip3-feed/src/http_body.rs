//! Bounded HTTP response helpers shared by outbound clients.

use reqwest::Response;
use std::fmt;

pub const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES: usize = 4096;

#[derive(Debug)]
pub enum BoundedBodyError {
    Transport(String),
    BodyTooLarge { limit: usize },
    InvalidUtf8,
}

impl fmt::Display for BoundedBodyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(message) => write!(formatter, "{message}"),
            Self::BodyTooLarge { limit } => {
                write!(formatter, "response body exceeds {limit} bytes")
            }
            Self::InvalidUtf8 => write!(formatter, "response body is not valid UTF-8"),
        }
    }
}

impl std::error::Error for BoundedBodyError {}

pub async fn read_bounded_text(
    response: Response,
    max_bytes: usize,
) -> Result<String, BoundedBodyError> {
    let bytes = read_bounded_bytes(response, max_bytes).await?;
    String::from_utf8(bytes).map_err(|_| BoundedBodyError::InvalidUtf8)
}

pub async fn read_bounded_bytes(
    mut response: Response,
    max_bytes: usize,
) -> Result<Vec<u8>, BoundedBodyError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| BoundedBodyError::Transport(error.to_string()))?
    {
        if body.len() + chunk.len() > max_bytes {
            return Err(BoundedBodyError::BodyTooLarge { limit: max_bytes });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub fn preview_error_body(body: &str, max_bytes: usize) -> String {
    if body.len() <= max_bytes {
        return body.to_owned();
    }
    let mut end = max_bytes.min(body.len());
    while end > 0 && !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...[truncated]", &body[..end])
}

#[cfg(test)]
mod tests {
    use super::preview_error_body;

    #[test]
    fn preview_truncates_long_error_bodies() {
        let body = "x".repeat(5000);
        let preview = preview_error_body(&body, 128);
        assert!(preview.len() < body.len());
        assert!(preview.ends_with("...[truncated]"));
    }
}
