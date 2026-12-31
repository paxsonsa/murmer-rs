//! How SWIM messages turn into bytes.

use bytes::{Buf, BufMut};
use foca::{Codec, Header, Member};

use super::config::NodeIdentity;
use super::framing::WIRE_CONFIG;

/// Writes and reads foca's messages with bincode.
///
/// This has to keep the format of the `BincodeCodec` that foca had before 2.0,
/// because nodes on murmer 0.6 use it. The data comes from other machines, so
/// it decodes with the limit in [`WIRE_CONFIG`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct SwimCodec;

#[derive(Debug, thiserror::Error)]
pub(crate) enum SwimCodecError {
    #[error("could not encode a SWIM message: {0}")]
    Encode(#[from] bincode::error::EncodeError),
    #[error("could not decode a SWIM message: {0}")]
    Decode(#[from] bincode::error::DecodeError),
}

// foca puts a header and any number of members in one buffer, so decoding has to
// stop right after the value it reads.
impl Codec<NodeIdentity> for SwimCodec {
    type Error = SwimCodecError;

    fn encode_header(
        &mut self,
        header: &Header<NodeIdentity>,
        buf: impl BufMut,
    ) -> Result<(), Self::Error> {
        bincode::serde::encode_into_std_write(header, &mut buf.writer(), WIRE_CONFIG)?;
        Ok(())
    }

    fn decode_header(&mut self, buf: impl Buf) -> Result<Header<NodeIdentity>, Self::Error> {
        Ok(bincode::serde::decode_from_std_read(
            &mut buf.reader(),
            WIRE_CONFIG,
        )?)
    }

    fn encode_member(
        &mut self,
        member: &Member<NodeIdentity>,
        buf: impl BufMut,
    ) -> Result<(), Self::Error> {
        bincode::serde::encode_into_std_write(member, &mut buf.writer(), WIRE_CONFIG)?;
        Ok(())
    }

    fn decode_member(&mut self, buf: impl Buf) -> Result<Member<NodeIdentity>, Self::Error> {
        Ok(bincode::serde::decode_from_std_read(
            &mut buf.reader(),
            WIRE_CONFIG,
        )?)
    }
}

#[cfg(test)]
mod tests {
    //! The hex in these tests was written by foca 1.0.0 and its `BincodeCodec`.
    //! If one fails, nodes on murmer 0.6 can't share a cluster with this version.
    //! Don't update the hex to make a test pass.

    use std::time::Duration;

    use foca::{Foca, Message, NoCustomBroadcast, Notification, Runtime, State, Timer};
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;
    use crate::cluster::net::NodeId;

    fn node(name: &str, port: u16, incarnation: u64) -> NodeIdentity {
        NodeIdentity::new_seeded(
            name,
            NodeId(format!("{name}-key")),
            "::1",
            port,
            incarnation,
        )
    }

    // The numbers cover each size that bincode writes them in.
    fn alice() -> NodeIdentity {
        node("alice", 7001, 1)
    }

    fn bob() -> NodeIdentity {
        node("bob", 80, u64::MAX)
    }

    fn carol() -> NodeIdentity {
        node("carol", 443, 70_000)
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn unhex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn headers_have_the_bytes_foca_1_wrote() {
        // From alice, incarnation 300, to bob.
        let start = "05616c69636509616c6963652d6b6579033a3a31fb591b01fb2c0103626f6207626f622d6b6579033a3a3150fdffffffffffffffff";
        let messages = [
            (Message::Ping(1), "0001"),
            (Message::Ack(255), "01ff"),
            (
                Message::PingReq {
                    target: carol(),
                    probe_number: 2,
                },
                "02056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc7011010002",
            ),
            (
                Message::IndirectPing {
                    origin: carol(),
                    probe_number: 3,
                },
                "03056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc7011010003",
            ),
            (
                Message::IndirectAck {
                    target: carol(),
                    probe_number: 4,
                },
                "04056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc7011010004",
            ),
            (
                Message::ForwardedAck {
                    origin: carol(),
                    probe_number: 5,
                },
                "05056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc7011010005",
            ),
            (Message::Announce, "06"),
            (Message::Feed, "07"),
            (Message::Gossip, "08"),
            (Message::Broadcast, "09"),
            (Message::TurnUndead, "0a"),
        ];
        for (message, end) in messages {
            let header = Header {
                src: alice(),
                src_incarnation: 300,
                dst: bob(),
                message,
            };
            let expected = format!("{start}{end}");

            let mut encoded = Vec::new();
            SwimCodec.encode_header(&header, &mut encoded).unwrap();
            assert_eq!(hex(&encoded), expected, "{header:?}");

            // It must leave what comes after the header.
            let data = [unhex(&expected), vec![1, 2, 3]].concat();
            let mut rest = data.as_slice();
            assert_eq!(SwimCodec.decode_header(&mut rest).unwrap(), header);
            assert_eq!(rest, [1, 2, 3]);
        }
    }

    #[test]
    fn members_have_the_bytes_foca_1_wrote() {
        let members = [
            (
                Member::new(alice(), 0, State::Alive),
                "05616c69636509616c6963652d6b6579033a3a31fb591b010000",
            ),
            (
                Member::new(bob(), 300, State::Suspect),
                "03626f6207626f622d6b6579033a3a3150fdfffffffffffffffffb2c0101",
            ),
            (
                Member::new(carol(), u16::MAX, State::Down),
                "056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc70110100fbffff02",
            ),
        ];
        for (member, expected) in members {
            let mut encoded = Vec::new();
            SwimCodec.encode_member(&member, &mut encoded).unwrap();
            assert_eq!(hex(&encoded), expected, "{member:?}");

            let data = [unhex(expected), vec![1, 2, 3]].concat();
            let mut rest = data.as_slice();
            assert_eq!(SwimCodec.decode_member(&mut rest).unwrap(), member);
            assert_eq!(rest, [1, 2, 3]);
        }
    }

    #[derive(Default)]
    struct Sent(Vec<Vec<u8>>);

    impl Runtime<NodeIdentity> for &mut Sent {
        fn notify(&mut self, _: Notification<'_, NodeIdentity>) {}
        fn send_to(&mut self, _: NodeIdentity, data: &[u8]) {
            self.0.push(data.to_vec());
        }
        fn submit_after(&mut self, _: Timer<NodeIdentity>, _: Duration) {}
    }

    fn foca(identity: NodeIdentity) -> Foca<NodeIdentity, SwimCodec, StdRng, NoCustomBroadcast> {
        Foca::new(
            identity,
            foca::Config::simple(),
            StdRng::seed_from_u64(1),
            SwimCodec,
        )
    }

    /// The codec only writes the parts of a packet. foca puts them together, so
    /// this one checks foca too.
    #[test]
    fn a_whole_packet_has_the_bytes_foca_1_sent() {
        // alice tells bob that bob is alive and carol is down.
        let packet = "05616c69636509616c6963652d6b6579033a3a31fb591b010003626f6207626f622d6b6579033a3a3150fdffffffffffffffff080002056361726f6c096361726f6c2d6b6579033a3a31fbbb01fc70110100070203626f6207626f622d6b6579033a3a3150fdffffffffffffffff0000";

        let mut sent = Sent::default();
        let mut on_alice = foca(alice());
        let updates = [Member::alive(bob()), Member::new(carol(), 7, State::Down)];
        on_alice
            .apply_many(updates.into_iter(), true, &mut sent)
            .unwrap();
        on_alice.gossip(&mut sent).unwrap();
        assert_eq!(sent.0.iter().map(|p| hex(p)).collect::<Vec<_>>(), [packet]);

        let mut on_bob = foca(bob());
        on_bob
            .handle_data(&unhex(packet), &mut Sent::default())
            .unwrap();
        let mut seen: Vec<_> = on_bob.iter_membership_state().cloned().collect();
        seen.sort_by_key(|m| m.id().name.clone());
        assert_eq!(
            seen,
            [Member::alive(alice()), Member::new(carol(), 7, State::Down)]
        );
    }

    #[test]
    fn a_made_up_length_is_an_error_and_not_an_allocation() {
        for len in [1u64 << 40, 1 << 62, u64::MAX] {
            // Both start with the node's name. 253 is bincode's marker for a
            // full-size u64.
            let data = [&[253], len.to_le_bytes().as_slice()].concat();
            for error in [
                SwimCodec.decode_header(data.as_slice()).unwrap_err(),
                SwimCodec.decode_member(data.as_slice()).unwrap_err(),
            ] {
                assert!(
                    matches!(
                        error,
                        SwimCodecError::Decode(bincode::error::DecodeError::LimitExceeded)
                    ),
                    "{error:?}"
                );
            }
        }
    }
}
