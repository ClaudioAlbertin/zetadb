// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use prost::Message as _;
use raft_proto::prelude::*;
use raft_proto::protocompat::PbMessageExt;

#[test]
fn entry_wire_format_and_accessors() {
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryConfChangeV2);
    entry.set_term(2);
    entry.set_index(3);
    entry.set_data(b"data".to_vec().into());
    entry.set_context(b"ctx".to_vec().into());
    let bytes = b"\x08\x02\x10\x02\x18\x03\x22\x04data\x32\x03ctx";
    assert_eq!(entry.encode_to_vec(), bytes);
    assert_eq!(entry.write_to_bytes().unwrap(), bytes);
    assert_eq!(entry.compute_size() as usize, bytes.len());
    assert_eq!(Entry::decode(bytes.as_slice()).unwrap(), entry);
    let mut decoded = Entry::default();
    decoded.merge_from_bytes(bytes).unwrap();
    assert_eq!(decoded.get_entry_type(), EntryType::EntryConfChangeV2);
    assert_eq!(decoded.take_data(), &b"data"[..]);
    assert!(Entry::decode([0x80].as_slice()).is_err());
}

#[test]
fn nested_messages_and_configuration_changes() {
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgSnapshot);
    message.mut_snapshot().mut_metadata().set_index(42);
    message
        .mut_snapshot()
        .mut_metadata()
        .mut_conf_state()
        .mut_voters()
        .extend([1, 2, 3]);
    message.mut_entries().push(Entry::default());
    let decoded = Message::decode(message.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, message);
    assert_eq!(decoded.get_msg_type(), MessageType::MsgSnapshot);
    assert_eq!(decoded.get_snapshot().get_metadata().get_index(), 42);

    let mut change = ConfChangeSingle::default();
    change.set_change_type(ConfChangeType::AddLearnerNode);
    change.set_node_id(4);
    let mut changes = ConfChangeV2::default();
    changes.set_transition(ConfChangeTransition::Explicit);
    changes.mut_changes().push(change);
    let decoded = ConfChangeV2::decode(changes.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, changes);
    assert_eq!(decoded.get_transition(), ConfChangeTransition::Explicit);
    assert_eq!(
        decoded.get_changes()[0].get_change_type(),
        ConfChangeType::AddLearnerNode
    );
}

fn hex(m: impl prost::Message) -> String {
    let bytes = m.encode_to_vec();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Zeta: what rust-protobuf 2 wrote for the same messages, as logs and
/// peers from before the change to prost do.
#[test]
fn encodes_as_rust_protobuf_did() {
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryConfChangeV2);
    (entry.term, entry.index) = (3, 300);
    entry.data = vec![0, 1, 255].into();
    entry.context = vec![7].into();
    assert_eq!(hex(entry.clone()), "0802100318ac0222030001ff320107");
    assert_eq!(hex(Entry::default()), "");

    let conf_state = ConfState {
        voters: vec![1, 2, 1 << 40],
        learners: vec![4],
        voters_outgoing: vec![1, 5],
        learners_next: vec![6],
        auto_leave: true,
    };
    assert_eq!(
        hex(conf_state.clone()),
        "080108020880808080802010041801180520062801"
    );

    let mut learner = ConfChangeSingle::default();
    learner.set_change_type(ConfChangeType::AddLearnerNode);
    learner.node_id = 9;
    let mut change = ConfChangeV2::default();
    change.set_transition(ConfChangeTransition::Explicit);
    change.changes = vec![learner, ConfChangeSingle::default()];
    change.context = vec![1, 2].into();
    assert_eq!(hex(change), "080212040802100912001a020102");

    let hard_state = HardState {
        term: 5,
        vote: 1,
        commit: u64::MAX,
    };
    assert_eq!(hex(hard_state), "0805100118ffffffffffffffffff01");

    let mut snapshot = Snapshot {
        data: vec![5; 3].into(),
        ..Default::default()
    };
    snapshot.mut_metadata().index = 11;
    snapshot.mut_metadata().term = 2;
    snapshot.mut_metadata().set_conf_state(conf_state);
    let mut message = Message {
        to: 2,
        from: 1,
        term: 5,
        log_term: 4,
        index: 299,
        entries: vec![entry, Entry::default()],
        commit: 298,
        commit_term: 4,
        snapshot: Some(snapshot),
        request_snapshot: 8,
        reject: true,
        reject_hint: 7,
        context: vec![9].into(),
        deprecated_priority: 3,
        priority: -1,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgSnapshot);
    // The same fields, but prost orders them by number, and rust-protobuf as
    // they are declared. Of what Zeta uses, only messages between nodes have
    // any out of order.
    let old = "0807100218012005280430ab023a0f0802100318ac0222030001ff3201073a0040aa0278044a220a03050505121b0a15080108020880808080802010041801180520062801100b180268085001580762010970038001ffffffffffffffffff01";
    let old: Vec<u8> = (0..old.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&old[i..i + 2], 16).unwrap())
        .collect();
    assert_eq!(message.encoded_len(), old.len());
    assert_eq!(Message::decode(&old[..]).unwrap(), message);
}

/// Zeta: a peer may send any number as an enum. It reads as the default, and
/// must not panic.
#[test]
fn an_unknown_enum_value_reads_as_the_default() {
    let message = Message::decode(&b"\x08\x63\x10\x02"[..]).unwrap();
    assert_eq!((message.msg_type, message.to), (99, 2));
    assert_eq!(message.get_msg_type(), MessageType::MsgHup);
    let entry = Entry::decode(&b"\x08\x63"[..]).unwrap();
    assert_eq!(entry.get_entry_type(), EntryType::EntryNormal);
}

/// Zeta: rust-protobuf 2 recursed as deep as the input said
/// (RUSTSEC-2024-0437).
#[test]
fn refuses_input_nested_too_deeply() {
    // The start of a group in the unknown field 99, again and again.
    let nested = [0x9b, 0x06].repeat(1_000_000);
    assert!(Message::decode(&nested[..]).is_err());
}
