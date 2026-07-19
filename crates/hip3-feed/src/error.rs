use hip3_types::RegistryError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MetadataError {
    #[error("metadata transport failed: {0}")]
    Transport(String),
    #[error("metadata HTTP request returned status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("invalid metadata base URL: {0}")]
    InvalidBaseUrl(String),
    #[error("metadata JSON decoding failed for {context}: {source}")]
    Json { context: String, #[source] source: serde_json::Error },
    #[error("malformed metadata: {0}")]
    Malformed(String),
    #[error("incomplete metadata snapshot: {0}")]
    IncompleteSnapshot(String),
    #[error("missing metadata response: {0}")]
    MissingResponse(String),
    #[error("normalized metadata registry rejected snapshot: {0}")]
    Registry(#[source] RegistryError),
}
