//! How two nodes find out that they have the same cookie.
//!
//! Neither of them sends it. A node can end up dialing a stranger, because anyone
//! on the network can announce the right mDNS service, and the stranger would
//! learn the cookie. So each side sends a proof instead. That's a hash of the
//! cookie and some secret bytes that only the two ends of this connection have,
//! which makes it worthless on any other connection. The two sides hash different
//! bytes, or a peer could answer with the proof it was just sent.
//!
//! The side that dialed goes first. Whoever has a proof can try cookies until one
//! fits, and this way a node doesn't hand one to everybody who connects.

use iroh::endpoint::{Connection, RecvStream, SendStream, Side, VarInt};

use super::error::ClusterError;

/// A key made from the cluster's cookie.
pub(super) struct Cookie([u8; 32]);

impl Cookie {
    pub fn new(cookie: &str) -> Self {
        Self(blake3::derive_key(
            "murmer cluster cookie, protocol 2",
            cookie.as_bytes(),
        ))
    }

    /// Prove to the peer that we have the cookie, and check that the peer has it.
    ///
    /// This has to be the first thing on the connection's first stream. Until it
    /// succeeds we have read 32 bytes from the peer and decoded nothing.
    pub async fn exchange_proofs(
        &self,
        connection: &Connection,
        send: &mut SendStream,
        recv: &mut RecvStream,
    ) -> Result<(), ClusterError> {
        let ours = self.proof(connection, connection.side())?;
        let theirs = self.proof(connection, !connection.side())?;
        if connection.side().is_client() {
            send_proof(send, ours).await?;
            check_proof(connection, recv, theirs).await
        } else {
            check_proof(connection, recv, theirs).await?;
            send_proof(send, ours).await
        }
    }

    /// What `side` of this connection sends to prove that it has the cookie.
    fn proof(&self, connection: &Connection, side: Side) -> Result<blake3::Hash, ClusterError> {
        let label: &[u8] = match side {
            Side::Client => b"EXPORTER-murmer-cookie-dialer",
            Side::Server => b"EXPORTER-murmer-cookie-acceptor",
        };
        let mut secret = [0; 32];
        connection
            .export_keying_material(&mut secret, label, b"")
            .map_err(|_| ClusterError::Tls("no keying material for the cookie proof".into()))?;
        Ok(blake3::keyed_hash(&self.0, &secret))
    }
}

async fn send_proof(send: &mut SendStream, proof: blake3::Hash) -> Result<(), ClusterError> {
    send.write_all(proof.as_bytes())
        .await
        .map_err(|e| ClusterError::Transport(e.to_string()))
}

async fn check_proof(
    connection: &Connection,
    recv: &mut RecvStream,
    expected: blake3::Hash,
) -> Result<(), ClusterError> {
    let mut proof = [0; blake3::OUT_LEN];
    recv.read_exact(&mut proof)
        .await
        .map_err(|e| ClusterError::HandshakeFailed(e.to_string()))?;
    // Comparing two `Hash`es takes the same time wherever they differ.
    if blake3::Hash::from_bytes(proof) == expected {
        return Ok(());
    }
    connection.close(VarInt::from_u32(1), b"cookie mismatch");
    Err(ClusterError::Refused(format!(
        "{} doesn't have our cookie",
        connection.remote_id()
    )))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use iroh::endpoint::{ConnectionError, presets};
    use iroh::{Endpoint, EndpointAddr, SecretKey, TransportAddr};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::cluster::allowlist::Allowlist;
    use crate::cluster::config::{NodeClass, NodeIdentity, TransportTuning};
    use crate::cluster::framing::PROTOCOL_VERSION;
    use crate::cluster::net::{Net, NodeId, PeerAddr};
    use crate::cluster::transport::{MURMER_ALPN, Transport};

    const COOKIE: &str = "the-real-cookie";
    const NAME: &str = "a-name-strangers-should-not-see";
    const OLD_ALPN: &[u8] = b"murmer/cluster/1";

    #[test]
    fn nodes_with_another_protocol_version_ask_for_another_alpn() {
        let alpn = format!("murmer/cluster/{PROTOCOL_VERSION}");
        assert_eq!(MURMER_ALPN, alpn.as_bytes());
    }

    #[tokio::test]
    async fn a_stranger_we_dial_learns_nothing() {
        let node = node().await;
        let stranger = endpoint(MURMER_ALPN).await;

        let stranger_side = async {
            let connection = accept(&stranger).await;
            let (mut send, mut recv) = connection.accept_bi().await.unwrap();
            let mut heard = vec![0; 32];
            recv.read_exact(&mut heard).await.unwrap();

            // The node waits for our proof now, and we have none.
            let mut more = [0; 1024];
            let quiet = tokio::time::timeout(Duration::from_millis(300), recv.read(&mut more));
            assert!(quiet.await.is_err(), "the node said more than its proof");
            send.write_all(&[7; 32]).await.unwrap();
            while let Ok(Some(n)) = recv.read(&mut more).await {
                heard.extend_from_slice(&more[..n]);
            }
            let proof = Cookie::new(COOKIE).proof(&connection, Side::Client);
            assert_eq!(heard, proof.unwrap().as_bytes(), "more than its proof");
            assert_refused(&connection).await;
        };
        let (dialed, ()) = tokio::join!(node.connect(peer(&stranger)), stranger_side);

        let why = refusal(dialed);
        assert!(why.contains("doesn't have our cookie"), "{why}");
        assert!(node.connected_nodes().await.is_empty());
    }

    #[tokio::test]
    async fn sending_our_own_proof_back_does_not_work() {
        let node = node().await;
        let mirror = endpoint(MURMER_ALPN).await;

        let mirror_side = async {
            let connection = accept(&mirror).await;
            let (mut send, mut recv) = connection.accept_bi().await.unwrap();
            let mut proof = [0; 32];
            recv.read_exact(&mut proof).await.unwrap();
            send.write_all(&proof).await.unwrap();
            assert_refused(&connection).await;
        };
        let (dialed, ()) = tokio::join!(node.connect(peer(&mirror)), mirror_side);

        assert!(dialed.is_err());
    }

    #[tokio::test]
    async fn a_proof_is_worthless_on_another_connection() {
        let victim = node().await;
        let target = node().await;
        let middle = endpoint(MURMER_ALPN).await;

        // The victim dials us, and we try to join the target with its proof.
        let middle_side = async {
            let from_victim = accept(&middle).await;
            let (_send, mut recv) = from_victim.accept_bi().await.unwrap();
            let mut proof = [0; 32];
            recv.read_exact(&mut proof).await.unwrap();

            let to_target = dial(&middle, &target, MURMER_ALPN).await.unwrap();
            assert_eq!(answer_to(&to_target, &proof).await, []);
            from_victim.close(VarInt::from_u32(0), b"");
        };
        let (dialed, ()) = tokio::join!(victim.connect(peer(&middle)), middle_side);

        assert!(dialed.is_err());
        assert!(target.connected_nodes().await.is_empty());
    }

    #[tokio::test]
    async fn a_node_only_answers_the_right_proof() {
        let node = node().await;
        let caller = endpoint(MURMER_ALPN).await;
        let connect = async || dial(&caller, &node, MURMER_ALPN).await.unwrap();

        let c = connect().await;
        assert_eq!(answer_to(&c, &[0; 32]).await, [], "a made-up proof");
        let c = connect().await;
        let wrong = Cookie::new("another-cookie").proof(&c, Side::Client);
        assert_eq!(answer_to(&c, wrong.unwrap().as_bytes()).await, []);
        let c = connect().await;
        let wrong_side = Cookie::new(COOKIE).proof(&c, Side::Server);
        assert_eq!(answer_to(&c, wrong_side.unwrap().as_bytes()).await, []);

        // With the right one it proves itself too, and then waits for us.
        let c = connect().await;
        let cookie = Cookie::new(COOKIE);
        let (mut send, mut recv) = c.open_bi().await.unwrap();
        let proof = cookie.proof(&c, Side::Client).unwrap();
        send.write_all(proof.as_bytes()).await.unwrap();
        let mut answer = [0; 32];
        recv.read_exact(&mut answer).await.unwrap();
        assert_eq!(cookie.proof(&c, Side::Server).unwrap(), answer);
    }

    #[tokio::test]
    async fn a_caller_has_to_go_first() {
        let node = node().await;
        let caller = endpoint(MURMER_ALPN).await;
        let connection = dial(&caller, &node, MURMER_ALPN).await.unwrap();

        // The node only sees the stream once there's something on it.
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        send.write_all(&[0; 31]).await.unwrap();

        let mut answer = [0; 32];
        let answer = tokio::time::timeout(Duration::from_millis(300), recv.read(&mut answer)).await;
        assert!(answer.is_err(), "the node didn't wait for our proof");
    }

    #[tokio::test]
    async fn another_protocol_version_is_refused_with_a_reason() {
        let node = node().await;
        let old = endpoint(OLD_ALPN).await;

        // It doesn't matter who dials.
        let old_side = async {
            let incoming = old.accept().await.unwrap();
            assert!(incoming.await.is_err());
        };
        let (dialed, ()) = tokio::join!(node.connect(peer(&old)), old_side);
        let why = refusal(dialed);
        assert!(why.contains("protocol version 2"), "{why}");
        assert!(why.contains("another version of murmer"), "{why}");

        assert!(dial(&old, &node, OLD_ALPN).await.is_err());
        assert!(node.connected_nodes().await.is_empty());
    }

    /// What a node says if `proof` is the first thing we send. If that's nothing,
    /// it also has to close the connection because of the cookie.
    async fn answer_to(connection: &Connection, proof: &[u8]) -> Vec<u8> {
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        send.write_all(proof).await.unwrap();
        let mut answer = vec![0; 1024];
        match recv.read(&mut answer).await {
            Ok(Some(n)) => answer[..n].to_vec(),
            _ => {
                assert_refused(connection).await;
                vec![]
            }
        }
    }

    async fn assert_refused(connection: &Connection) {
        let closed = tokio::time::timeout(Duration::from_secs(5), connection.closed()).await;
        match closed.expect("the node is still waiting") {
            ConnectionError::ApplicationClosed(close) => {
                assert_eq!(close.error_code, VarInt::from_u32(1), "{close}");
            }
            other => panic!("not refused because of the cookie: {other}"),
        }
    }

    /// The reason a dial was refused. Nodes log these, but not other failures.
    fn refusal<T>(dialed: Result<T, ClusterError>) -> String {
        match dialed {
            Err(ClusterError::Refused(why)) => why,
            Err(other) => panic!("failed for another reason: {other}"),
            Ok(_) => panic!("not refused"),
        }
    }

    /// A real node, with the real cookie.
    async fn node() -> Arc<Transport> {
        crate::cluster::install_default_crypto();
        let key = SecretKey::generate();
        let (node, _incoming, _events) = Transport::bind(
            NodeIdentity::new(NAME, key.public(), "127.0.0.1", 0),
            key,
            COOKIE.into(),
            vec![],
            NodeClass::Worker,
            HashMap::new(),
            TransportTuning::default(),
            Allowlist::open(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        node
    }

    /// Somebody who speaks QUIC but doesn't use our handshake.
    async fn endpoint(alpn: &[u8]) -> Endpoint {
        crate::cluster::install_default_crypto();
        Endpoint::builder(presets::Minimal)
            .alpns(vec![alpn.to_vec()])
            .bind_addr("127.0.0.1:0")
            .unwrap()
            .bind()
            .await
            .unwrap()
    }

    async fn accept(endpoint: &Endpoint) -> Connection {
        endpoint.accept().await.unwrap().await.unwrap()
    }

    async fn dial(
        from: &Endpoint,
        node: &Transport,
        alpn: &[u8],
    ) -> Result<Connection, iroh::endpoint::ConnectError> {
        let id = node.identity().endpoint_id.0.parse().unwrap();
        let address = TransportAddr::Ip(node.local_addr());
        from.connect(EndpointAddr::from_parts(id, [address]), alpn)
            .await
    }

    fn peer(endpoint: &Endpoint) -> PeerAddr {
        PeerAddr {
            id: NodeId(endpoint.id().to_string()),
            hint: endpoint.bound_sockets(),
        }
    }
}
