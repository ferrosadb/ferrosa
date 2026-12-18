// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Which encoding a forwarded Raft command is sent in.
//!
//! A follower forwards a `RaftCommand` to the leader either as the shipped
//! bincode body or as the Cap'n Proto `ForwardedRaftCommand` frame
//! (`crate::raft_forward_codec`). The frame is chosen only when the leader can
//! read everything the command carries:
//!
//! | leader advertised | command | sent as |
//! |---|---|---|
//! | nothing (unknown peer) | any | bincode |
//! | no `CAP_RAFT_SCHEMA_CAPNP` | any | bincode |
//! | `CAP_RAFT_SCHEMA_CAPNP` only (v0.41.4, v0.41.5) | not framed | bincode |
//! | `CAP_RAFT_SCHEMA_CAPNP` only (v0.41.4, v0.41.5) | framed, no `char_width` | Cap'n Proto |
//! | `CAP_RAFT_SCHEMA_CAPNP` only (v0.41.4, v0.41.5) | framed, a column with `char_width` | bincode |
//! | both bits | framed | Cap'n Proto |
//! | both bits | not framed | bincode |
//!
//! The fifth row is the one that matters. A v0.41.4 or v0.41.5 frame reader
//! has no `charWidth` field and ignores it, so a width sent to it in the frame
//! would be committed as `None` with no error anywhere. In bincode the width
//! forces the layout that carries it: v0.41.5 reads it, and v0.41.4 refuses
//! the command by name. Either way nothing is dropped silently.
//!
//! This module is plain code over integers and booleans on purpose: it is
//! extracted to Lean (`specs/lean4-rust`, module `ForwardEncoding`) and the
//! table above is proved there. Keep it free of generics, traits, allocation
//! and items from other crates: the two capability bits are restated here, so
//! the extraction is a function of this file alone, and a test pins each one
//! to its `ferrosa_net::handshake` definition.

/// `ferrosa_net::handshake::CAP_RAFT_SCHEMA_CAPNP`: the leader reads the frame.
pub const CAP_RAFT_SCHEMA_CAPNP: u32 = 1 << 7;

/// `ferrosa_net::handshake::CAP_RAFT_SCHEMA_CHAR_WIDTH`: the leader's frame
/// reader reads `charWidth`.
pub const CAP_RAFT_SCHEMA_CHAR_WIDTH: u32 = 1 << 15;

/// The body encoding of one forwarded command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardEncoding {
    /// The shipped bincode body, which every build reads.
    Bincode,
    /// The `[magic][version]`-prefixed Cap'n Proto frame.
    Capnp,
}

/// Whether `capabilities` has every bit of `bits`.
fn has_all(capabilities: u32, bits: u32) -> bool {
    capabilities & bits == bits
}

/// The encoding to send a command in.
///
/// `leader_capabilities` is what the leader advertised (`None` for a peer
/// never seen to advertise anything); `framed` is whether the frame covers
/// the command's op; `carries_char_width` is whether any column in it has a
/// `char_width`. See the module table.
pub fn choose_encoding(
    leader_capabilities: Option<u32>,
    framed: bool,
    carries_char_width: bool,
) -> ForwardEncoding {
    let Some(capabilities) = leader_capabilities else {
        return ForwardEncoding::Bincode;
    };
    if !framed || !has_all(capabilities, CAP_RAFT_SCHEMA_CAPNP) {
        return ForwardEncoding::Bincode;
    }
    if carries_char_width && !has_all(capabilities, CAP_RAFT_SCHEMA_CHAR_WIDTH) {
        return ForwardEncoding::Bincode;
    }
    ForwardEncoding::Capnp
}

/// Whether a Raft member that advertised `member_capabilities` reads a schema
/// entry whose columns carry a `char_width` (`None`: never seen to advertise
/// anything, so it does not).
///
/// This is the per-member half of the cluster gate in
/// `ddl_path::require_members_read_char_width` (CL-102): such a DDL is
/// proposed only when every other member answers `true`. A member that cannot
/// read the width either fails every AppendEntries after the entry (0.38.10
/// as a follower: Raft stops committing) or, as leader, commits the table
/// without it (0.38.10 over the JSON forward). Only this build advertises the
/// bit, so v0.41.4 and v0.41.5 members are refused too.
pub fn member_reads_char_width(member_capabilities: Option<u32>) -> bool {
    match member_capabilities {
        Some(capabilities) => has_all(capabilities, CAP_RAFT_SCHEMA_CHAR_WIDTH),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A member reads a width exactly when it advertised the width bit; an
    /// unknown member does not, and the frame bit alone (v0.41.4, v0.41.5)
    /// is not enough.
    #[test]
    fn only_a_member_advertising_the_width_bit_reads_a_width() {
        assert!(!member_reads_char_width(None));
        assert!(!member_reads_char_width(Some(0)));
        assert!(!member_reads_char_width(Some(OLD_LEADER)));
        assert!(member_reads_char_width(Some(NEW_LEADER)));
        assert!(member_reads_char_width(Some(CAP_RAFT_SCHEMA_CHAR_WIDTH)));
        assert!(member_reads_char_width(Some(
            ferrosa_net::handshake::LOCAL_CAPABILITIES
        )));
    }

    const OLD_LEADER: u32 = CAP_RAFT_SCHEMA_CAPNP;
    const NEW_LEADER: u32 = CAP_RAFT_SCHEMA_CAPNP | CAP_RAFT_SCHEMA_CHAR_WIDTH;

    /// The restated bits are the handshake's bits, and this build advertises
    /// both, so the decision reads the same bits the handshake sends.
    #[test]
    fn the_restated_bits_are_the_handshake_bits() {
        use ferrosa_net::handshake as hs;
        assert_eq!(CAP_RAFT_SCHEMA_CAPNP, hs::CAP_RAFT_SCHEMA_CAPNP);
        assert_eq!(CAP_RAFT_SCHEMA_CHAR_WIDTH, hs::CAP_RAFT_SCHEMA_CHAR_WIDTH);
        assert_eq!(
            choose_encoding(Some(hs::LOCAL_CAPABILITIES), true, true),
            ForwardEncoding::Capnp
        );
    }

    /// Every row of the module table, and every input combination.
    #[test]
    fn the_encoding_table_holds_for_every_input() {
        use ForwardEncoding::{Bincode, Capnp};
        for caps in [
            None,
            Some(0),
            Some(CAP_RAFT_SCHEMA_CHAR_WIDTH),
            Some(OLD_LEADER),
            Some(NEW_LEADER),
            Some(u32::MAX),
        ] {
            for framed in [false, true] {
                for width in [false, true] {
                    let capnp = caps.is_some_and(|c| c & CAP_RAFT_SCHEMA_CAPNP != 0);
                    let reads_width = caps.is_some_and(|c| c & CAP_RAFT_SCHEMA_CHAR_WIDTH != 0);
                    let want = if capnp && framed && (!width || reads_width) {
                        Capnp
                    } else {
                        Bincode
                    };
                    assert_eq!(
                        choose_encoding(caps, framed, width),
                        want,
                        "caps={caps:?} framed={framed} width={width}"
                    );
                }
            }
        }
    }

    /// The case the module exists for: a width never goes in a frame an old
    /// leader reads, and a command without one still does.
    #[test]
    fn an_old_leader_gets_a_width_as_bincode_and_the_rest_as_capnp() {
        assert_eq!(
            choose_encoding(Some(OLD_LEADER), true, true),
            ForwardEncoding::Bincode
        );
        assert_eq!(
            choose_encoding(Some(OLD_LEADER), true, false),
            ForwardEncoding::Capnp
        );
        assert_eq!(
            choose_encoding(Some(NEW_LEADER), true, true),
            ForwardEncoding::Capnp
        );
    }

    /// The width bit alone is not the frame bit: a peer advertising only it
    /// (no build does) is not sent a frame.
    #[test]
    fn the_width_bit_without_the_frame_bit_is_bincode() {
        assert_eq!(
            choose_encoding(Some(CAP_RAFT_SCHEMA_CHAR_WIDTH), true, true),
            ForwardEncoding::Bincode
        );
    }
}
