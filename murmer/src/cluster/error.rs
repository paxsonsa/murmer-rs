/// Errors that can occur in the clustering layer.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    #[error("transport error: {0}")]
    Transport(String),

    #[error("connection error: {0}")]
    Connection(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("TLS error: {0}")]
    Tls(String),

    #[error("node key file error: {0}")]
    KeyFile(String),

    #[error("allowlist file error: {0}")]
    AllowlistFile(String),

    #[error("connection from {0} rejected: endpoint not in allowlist")]
    NotInAllowlist(String),

    #[error("handshake failed: {0}")]
    HandshakeFailed(String),

    /// One of the two nodes won't talk to the other, because of the cookie, the
    /// protocol version or the allowlist. Trying again won't help.
    #[error("{0}")]
    Refused(String),

    #[error("node not found: {0}")]
    NodeNotFound(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("deserialization error: {0}")]
    Deserialization(String),

    #[error("timeout: {0}")]
    Timeout(String),
}
