//! Accessors of the messages that `prost` generates, named as in
//! rust-protobuf 2, which raft-rs was written for. Made once with
//! `protobuf-build` 0.16.1 and ours to edit since: a new field needs its own here.
//!
//! Unlike the original, an enum value that this version does not know reads as
//! the default, as with rust-protobuf, and does not panic: a peer may send any.

use bytes::Bytes;

use crate::eraftpb::*;

impl Entry {
    pub fn new_() -> Entry {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<Entry> = std::sync::LazyLock::new(Entry::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_entry_type(&mut self) {
        self.entry_type = 0
    }
    #[inline]
    pub fn get_entry_type(&self) -> EntryType {
        EntryType::try_from(self.entry_type).unwrap_or_default()
    }
    #[inline]
    pub fn clear_term(&mut self) {
        self.term = 0
    }
    #[inline]
    pub fn set_term(&mut self, v: u64) {
        self.term = v;
    }
    #[inline]
    pub fn get_term(&self) -> u64 {
        self.term
    }
    #[inline]
    pub fn clear_index(&mut self) {
        self.index = 0
    }
    #[inline]
    pub fn set_index(&mut self, v: u64) {
        self.index = v;
    }
    #[inline]
    pub fn get_index(&self) -> u64 {
        self.index
    }
    #[inline]
    pub fn clear_data(&mut self) {
        self.data.clear();
    }
    #[inline]
    pub fn set_data(&mut self, v: Bytes) {
        self.data = v;
    }
    #[inline]
    pub fn get_data(&self) -> &[u8] {
        &self.data
    }
    #[inline]
    pub fn mut_data(&mut self) -> &mut Bytes {
        &mut self.data
    }
    #[inline]
    pub fn take_data(&mut self) -> Bytes {
        std::mem::take(&mut self.data)
    }
    #[inline]
    pub fn clear_context(&mut self) {
        self.context.clear();
    }
    #[inline]
    pub fn set_context(&mut self, v: Bytes) {
        self.context = v;
    }
    #[inline]
    pub fn get_context(&self) -> &[u8] {
        &self.context
    }
    #[inline]
    pub fn mut_context(&mut self) -> &mut Bytes {
        &mut self.context
    }
    #[inline]
    pub fn take_context(&mut self) -> Bytes {
        std::mem::take(&mut self.context)
    }
    #[inline]
    pub fn clear_sync_log(&mut self) {
        self.sync_log = false
    }
    #[inline]
    pub fn set_sync_log(&mut self, v: bool) {
        self.sync_log = v;
    }
    #[inline]
    pub fn get_sync_log(&self) -> bool {
        self.sync_log
    }
}
impl SnapshotMetadata {
    pub fn new_() -> SnapshotMetadata {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<SnapshotMetadata> =
            std::sync::LazyLock::new(SnapshotMetadata::default);
        &INSTANCE
    }
    #[inline]
    pub fn has_conf_state(&self) -> bool {
        self.conf_state.is_some()
    }
    #[inline]
    pub fn clear_conf_state(&mut self) {
        self.conf_state = None
    }
    #[inline]
    pub fn set_conf_state(&mut self, v: ConfState) {
        self.conf_state = Some(v);
    }
    #[inline]
    pub fn get_conf_state(&self) -> &ConfState {
        match self.conf_state.as_ref() {
            Some(v) => v,
            None => ConfState::default_ref(),
        }
    }
    #[inline]
    pub fn mut_conf_state(&mut self) -> &mut ConfState {
        if self.conf_state.is_none() {
            self.conf_state = Some(ConfState::default());
        }
        self.conf_state.as_mut().unwrap()
    }
    #[inline]
    pub fn take_conf_state(&mut self) -> ConfState {
        self.conf_state.take().unwrap_or_default()
    }
    #[inline]
    pub fn clear_index(&mut self) {
        self.index = 0
    }
    #[inline]
    pub fn set_index(&mut self, v: u64) {
        self.index = v;
    }
    #[inline]
    pub fn get_index(&self) -> u64 {
        self.index
    }
    #[inline]
    pub fn clear_term(&mut self) {
        self.term = 0
    }
    #[inline]
    pub fn set_term(&mut self, v: u64) {
        self.term = v;
    }
    #[inline]
    pub fn get_term(&self) -> u64 {
        self.term
    }
}
impl Snapshot {
    pub fn new_() -> Snapshot {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<Snapshot> =
            std::sync::LazyLock::new(Snapshot::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_data(&mut self) {
        self.data.clear();
    }
    #[inline]
    pub fn set_data(&mut self, v: Bytes) {
        self.data = v;
    }
    #[inline]
    pub fn get_data(&self) -> &[u8] {
        &self.data
    }
    #[inline]
    pub fn mut_data(&mut self) -> &mut Bytes {
        &mut self.data
    }
    #[inline]
    pub fn take_data(&mut self) -> Bytes {
        std::mem::take(&mut self.data)
    }
    #[inline]
    pub fn has_metadata(&self) -> bool {
        self.metadata.is_some()
    }
    #[inline]
    pub fn clear_metadata(&mut self) {
        self.metadata = None
    }
    #[inline]
    pub fn set_metadata(&mut self, v: SnapshotMetadata) {
        self.metadata = Some(v);
    }
    #[inline]
    pub fn get_metadata(&self) -> &SnapshotMetadata {
        match self.metadata.as_ref() {
            Some(v) => v,
            None => SnapshotMetadata::default_ref(),
        }
    }
    #[inline]
    pub fn mut_metadata(&mut self) -> &mut SnapshotMetadata {
        if self.metadata.is_none() {
            self.metadata = Some(SnapshotMetadata::default());
        }
        self.metadata.as_mut().unwrap()
    }
    #[inline]
    pub fn take_metadata(&mut self) -> SnapshotMetadata {
        self.metadata.take().unwrap_or_default()
    }
}
impl Message {
    pub fn new_() -> Message {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<Message> = std::sync::LazyLock::new(Message::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_msg_type(&mut self) {
        self.msg_type = 0
    }
    #[inline]
    pub fn get_msg_type(&self) -> MessageType {
        MessageType::try_from(self.msg_type).unwrap_or_default()
    }
    #[inline]
    pub fn clear_to(&mut self) {
        self.to = 0
    }
    #[inline]
    pub fn set_to(&mut self, v: u64) {
        self.to = v;
    }
    #[inline]
    pub fn get_to(&self) -> u64 {
        self.to
    }
    #[inline]
    pub fn clear_from(&mut self) {
        self.from = 0
    }
    #[inline]
    pub fn set_from(&mut self, v: u64) {
        self.from = v;
    }
    #[inline]
    pub fn get_from(&self) -> u64 {
        self.from
    }
    #[inline]
    pub fn clear_term(&mut self) {
        self.term = 0
    }
    #[inline]
    pub fn set_term(&mut self, v: u64) {
        self.term = v;
    }
    #[inline]
    pub fn get_term(&self) -> u64 {
        self.term
    }
    #[inline]
    pub fn clear_log_term(&mut self) {
        self.log_term = 0
    }
    #[inline]
    pub fn set_log_term(&mut self, v: u64) {
        self.log_term = v;
    }
    #[inline]
    pub fn get_log_term(&self) -> u64 {
        self.log_term
    }
    #[inline]
    pub fn clear_index(&mut self) {
        self.index = 0
    }
    #[inline]
    pub fn set_index(&mut self, v: u64) {
        self.index = v;
    }
    #[inline]
    pub fn get_index(&self) -> u64 {
        self.index
    }
    #[inline]
    pub fn clear_entries(&mut self) {
        self.entries.clear();
    }
    #[inline]
    pub fn set_entries(&mut self, v: ::std::vec::Vec<Entry>) {
        self.entries = v;
    }
    #[inline]
    pub fn get_entries(&self) -> &[Entry] {
        &self.entries
    }
    #[inline]
    pub fn mut_entries(&mut self) -> &mut ::std::vec::Vec<Entry> {
        &mut self.entries
    }
    #[inline]
    pub fn take_entries(&mut self) -> ::std::vec::Vec<Entry> {
        std::mem::take(&mut self.entries)
    }
    #[inline]
    pub fn clear_commit(&mut self) {
        self.commit = 0
    }
    #[inline]
    pub fn set_commit(&mut self, v: u64) {
        self.commit = v;
    }
    #[inline]
    pub fn get_commit(&self) -> u64 {
        self.commit
    }
    #[inline]
    pub fn clear_commit_term(&mut self) {
        self.commit_term = 0
    }
    #[inline]
    pub fn set_commit_term(&mut self, v: u64) {
        self.commit_term = v;
    }
    #[inline]
    pub fn get_commit_term(&self) -> u64 {
        self.commit_term
    }
    #[inline]
    pub fn has_snapshot(&self) -> bool {
        self.snapshot.is_some()
    }
    #[inline]
    pub fn clear_snapshot(&mut self) {
        self.snapshot = None
    }
    #[inline]
    pub fn set_snapshot(&mut self, v: Snapshot) {
        self.snapshot = Some(v);
    }
    #[inline]
    pub fn get_snapshot(&self) -> &Snapshot {
        match self.snapshot.as_ref() {
            Some(v) => v,
            None => Snapshot::default_ref(),
        }
    }
    #[inline]
    pub fn mut_snapshot(&mut self) -> &mut Snapshot {
        if self.snapshot.is_none() {
            self.snapshot = Some(Snapshot::default());
        }
        self.snapshot.as_mut().unwrap()
    }
    #[inline]
    pub fn take_snapshot(&mut self) -> Snapshot {
        self.snapshot.take().unwrap_or_default()
    }
    #[inline]
    pub fn clear_request_snapshot(&mut self) {
        self.request_snapshot = 0
    }
    #[inline]
    pub fn set_request_snapshot(&mut self, v: u64) {
        self.request_snapshot = v;
    }
    #[inline]
    pub fn get_request_snapshot(&self) -> u64 {
        self.request_snapshot
    }
    #[inline]
    pub fn clear_reject(&mut self) {
        self.reject = false
    }
    #[inline]
    pub fn set_reject(&mut self, v: bool) {
        self.reject = v;
    }
    #[inline]
    pub fn get_reject(&self) -> bool {
        self.reject
    }
    #[inline]
    pub fn clear_reject_hint(&mut self) {
        self.reject_hint = 0
    }
    #[inline]
    pub fn set_reject_hint(&mut self, v: u64) {
        self.reject_hint = v;
    }
    #[inline]
    pub fn get_reject_hint(&self) -> u64 {
        self.reject_hint
    }
    #[inline]
    pub fn clear_context(&mut self) {
        self.context.clear();
    }
    #[inline]
    pub fn set_context(&mut self, v: Bytes) {
        self.context = v;
    }
    #[inline]
    pub fn get_context(&self) -> &[u8] {
        &self.context
    }
    #[inline]
    pub fn mut_context(&mut self) -> &mut Bytes {
        &mut self.context
    }
    #[inline]
    pub fn take_context(&mut self) -> Bytes {
        std::mem::take(&mut self.context)
    }
    #[inline]
    pub fn clear_deprecated_priority(&mut self) {
        self.deprecated_priority = 0
    }
    #[inline]
    pub fn set_deprecated_priority(&mut self, v: u64) {
        self.deprecated_priority = v;
    }
    #[inline]
    pub fn get_deprecated_priority(&self) -> u64 {
        self.deprecated_priority
    }
    #[inline]
    pub fn clear_priority(&mut self) {
        self.priority = 0
    }
    #[inline]
    pub fn set_priority(&mut self, v: i64) {
        self.priority = v;
    }
    #[inline]
    pub fn get_priority(&self) -> i64 {
        self.priority
    }
}
impl HardState {
    pub fn new_() -> HardState {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<HardState> =
            std::sync::LazyLock::new(HardState::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_term(&mut self) {
        self.term = 0
    }
    #[inline]
    pub fn set_term(&mut self, v: u64) {
        self.term = v;
    }
    #[inline]
    pub fn get_term(&self) -> u64 {
        self.term
    }
    #[inline]
    pub fn clear_vote(&mut self) {
        self.vote = 0
    }
    #[inline]
    pub fn set_vote(&mut self, v: u64) {
        self.vote = v;
    }
    #[inline]
    pub fn get_vote(&self) -> u64 {
        self.vote
    }
    #[inline]
    pub fn clear_commit(&mut self) {
        self.commit = 0
    }
    #[inline]
    pub fn set_commit(&mut self, v: u64) {
        self.commit = v;
    }
    #[inline]
    pub fn get_commit(&self) -> u64 {
        self.commit
    }
}
impl ConfState {
    pub fn new_() -> ConfState {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<ConfState> =
            std::sync::LazyLock::new(ConfState::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_voters(&mut self) {
        self.voters.clear();
    }
    #[inline]
    pub fn set_voters(&mut self, v: ::std::vec::Vec<u64>) {
        self.voters = v;
    }
    #[inline]
    pub fn get_voters(&self) -> &[u64] {
        &self.voters
    }
    #[inline]
    pub fn mut_voters(&mut self) -> &mut ::std::vec::Vec<u64> {
        &mut self.voters
    }
    #[inline]
    pub fn take_voters(&mut self) -> ::std::vec::Vec<u64> {
        std::mem::take(&mut self.voters)
    }
    #[inline]
    pub fn clear_learners(&mut self) {
        self.learners.clear();
    }
    #[inline]
    pub fn set_learners(&mut self, v: ::std::vec::Vec<u64>) {
        self.learners = v;
    }
    #[inline]
    pub fn get_learners(&self) -> &[u64] {
        &self.learners
    }
    #[inline]
    pub fn mut_learners(&mut self) -> &mut ::std::vec::Vec<u64> {
        &mut self.learners
    }
    #[inline]
    pub fn take_learners(&mut self) -> ::std::vec::Vec<u64> {
        std::mem::take(&mut self.learners)
    }
    #[inline]
    pub fn clear_voters_outgoing(&mut self) {
        self.voters_outgoing.clear();
    }
    #[inline]
    pub fn set_voters_outgoing(&mut self, v: ::std::vec::Vec<u64>) {
        self.voters_outgoing = v;
    }
    #[inline]
    pub fn get_voters_outgoing(&self) -> &[u64] {
        &self.voters_outgoing
    }
    #[inline]
    pub fn mut_voters_outgoing(&mut self) -> &mut ::std::vec::Vec<u64> {
        &mut self.voters_outgoing
    }
    #[inline]
    pub fn take_voters_outgoing(&mut self) -> ::std::vec::Vec<u64> {
        std::mem::take(&mut self.voters_outgoing)
    }
    #[inline]
    pub fn clear_learners_next(&mut self) {
        self.learners_next.clear();
    }
    #[inline]
    pub fn set_learners_next(&mut self, v: ::std::vec::Vec<u64>) {
        self.learners_next = v;
    }
    #[inline]
    pub fn get_learners_next(&self) -> &[u64] {
        &self.learners_next
    }
    #[inline]
    pub fn mut_learners_next(&mut self) -> &mut ::std::vec::Vec<u64> {
        &mut self.learners_next
    }
    #[inline]
    pub fn take_learners_next(&mut self) -> ::std::vec::Vec<u64> {
        std::mem::take(&mut self.learners_next)
    }
    #[inline]
    pub fn clear_auto_leave(&mut self) {
        self.auto_leave = false
    }
    #[inline]
    pub fn set_auto_leave(&mut self, v: bool) {
        self.auto_leave = v;
    }
    #[inline]
    pub fn get_auto_leave(&self) -> bool {
        self.auto_leave
    }
}
impl ConfChange {
    pub fn new_() -> ConfChange {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<ConfChange> =
            std::sync::LazyLock::new(ConfChange::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_change_type(&mut self) {
        self.change_type = 0
    }
    #[inline]
    pub fn get_change_type(&self) -> ConfChangeType {
        ConfChangeType::try_from(self.change_type).unwrap_or_default()
    }
    #[inline]
    pub fn clear_node_id(&mut self) {
        self.node_id = 0
    }
    #[inline]
    pub fn set_node_id(&mut self, v: u64) {
        self.node_id = v;
    }
    #[inline]
    pub fn get_node_id(&self) -> u64 {
        self.node_id
    }
    #[inline]
    pub fn clear_context(&mut self) {
        self.context.clear();
    }
    #[inline]
    pub fn set_context(&mut self, v: Bytes) {
        self.context = v;
    }
    #[inline]
    pub fn get_context(&self) -> &[u8] {
        &self.context
    }
    #[inline]
    pub fn mut_context(&mut self) -> &mut Bytes {
        &mut self.context
    }
    #[inline]
    pub fn take_context(&mut self) -> Bytes {
        std::mem::take(&mut self.context)
    }
    #[inline]
    pub fn clear_id(&mut self) {
        self.id = 0
    }
    #[inline]
    pub fn set_id(&mut self, v: u64) {
        self.id = v;
    }
    #[inline]
    pub fn get_id(&self) -> u64 {
        self.id
    }
}
impl ConfChangeSingle {
    pub fn new_() -> ConfChangeSingle {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<ConfChangeSingle> =
            std::sync::LazyLock::new(ConfChangeSingle::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_change_type(&mut self) {
        self.change_type = 0
    }
    #[inline]
    pub fn get_change_type(&self) -> ConfChangeType {
        ConfChangeType::try_from(self.change_type).unwrap_or_default()
    }
    #[inline]
    pub fn clear_node_id(&mut self) {
        self.node_id = 0
    }
    #[inline]
    pub fn set_node_id(&mut self, v: u64) {
        self.node_id = v;
    }
    #[inline]
    pub fn get_node_id(&self) -> u64 {
        self.node_id
    }
}
impl ConfChangeV2 {
    pub fn new_() -> ConfChangeV2 {
        Default::default()
    }
    #[inline]
    pub fn default_ref() -> &'static Self {
        static INSTANCE: std::sync::LazyLock<ConfChangeV2> =
            std::sync::LazyLock::new(ConfChangeV2::default);
        &INSTANCE
    }
    #[inline]
    pub fn clear_transition(&mut self) {
        self.transition = 0
    }
    #[inline]
    pub fn get_transition(&self) -> ConfChangeTransition {
        ConfChangeTransition::try_from(self.transition).unwrap_or_default()
    }
    #[inline]
    pub fn clear_changes(&mut self) {
        self.changes.clear();
    }
    #[inline]
    pub fn set_changes(&mut self, v: ::std::vec::Vec<ConfChangeSingle>) {
        self.changes = v;
    }
    #[inline]
    pub fn get_changes(&self) -> &[ConfChangeSingle] {
        &self.changes
    }
    #[inline]
    pub fn mut_changes(&mut self) -> &mut ::std::vec::Vec<ConfChangeSingle> {
        &mut self.changes
    }
    #[inline]
    pub fn take_changes(&mut self) -> ::std::vec::Vec<ConfChangeSingle> {
        std::mem::take(&mut self.changes)
    }
    #[inline]
    pub fn clear_context(&mut self) {
        self.context.clear();
    }
    #[inline]
    pub fn set_context(&mut self, v: Bytes) {
        self.context = v;
    }
    #[inline]
    pub fn get_context(&self) -> &[u8] {
        &self.context
    }
    #[inline]
    pub fn mut_context(&mut self) -> &mut Bytes {
        &mut self.context
    }
    #[inline]
    pub fn take_context(&mut self) -> Bytes {
        std::mem::take(&mut self.context)
    }
}
impl EntryType {
    pub fn values() -> &'static [Self] {
        #[allow(deprecated)]
        static VALUES: &[EntryType] = &[
            EntryType::EntryNormal,
            EntryType::EntryConfChange,
            EntryType::EntryConfChangeV2,
        ];
        VALUES
    }
}
impl MessageType {
    pub fn values() -> &'static [Self] {
        #[allow(deprecated)]
        static VALUES: &[MessageType] = &[
            MessageType::MsgHup,
            MessageType::MsgBeat,
            MessageType::MsgPropose,
            MessageType::MsgAppend,
            MessageType::MsgAppendResponse,
            MessageType::MsgRequestVote,
            MessageType::MsgRequestVoteResponse,
            MessageType::MsgSnapshot,
            MessageType::MsgHeartbeat,
            MessageType::MsgHeartbeatResponse,
            MessageType::MsgUnreachable,
            MessageType::MsgSnapStatus,
            MessageType::MsgCheckQuorum,
            MessageType::MsgTransferLeader,
            MessageType::MsgTimeoutNow,
            MessageType::MsgReadIndex,
            MessageType::MsgReadIndexResp,
            MessageType::MsgRequestPreVote,
            MessageType::MsgRequestPreVoteResponse,
        ];
        VALUES
    }
}
impl ConfChangeTransition {
    pub fn values() -> &'static [Self] {
        #[allow(deprecated)]
        static VALUES: &[ConfChangeTransition] = &[
            ConfChangeTransition::Auto,
            ConfChangeTransition::Implicit,
            ConfChangeTransition::Explicit,
        ];
        VALUES
    }
}
impl ConfChangeType {
    pub fn values() -> &'static [Self] {
        #[allow(deprecated)]
        static VALUES: &[ConfChangeType] = &[
            ConfChangeType::AddNode,
            ConfChangeType::RemoveNode,
            ConfChangeType::AddLearnerNode,
        ];
        VALUES
    }
}
