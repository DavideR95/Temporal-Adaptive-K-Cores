//! Message queues and the message-cost model used to compare the two algorithms.
//!
//! This module is the accounting layer of the experiment: the simulation is judged
//! almost entirely on how many messages each algorithm needs, so what counts as
//! "one message" is defined here rather than at the call sites.

#![allow(dead_code)]

/// A single message exchanged between two nodes.
///
/// `to` is `None` for a broadcast (the recipients are the sender's current
/// neighbors, resolved by the caller) and `Some(id)` for a point-to-point send.
///
/// The **sign of `content` is meaningful** on the point-to-point path and selects
/// how the recipient interprets the payload: negative means the value is a
/// coreness estimate, positive means it is a degree. Broadcast messages always
/// carry a plain (positive) coreness.
/// A reset token additionally carries `ceiling`, the sender's own ceiling at the
/// moment it sent the token. It rides along rather than being sent separately
/// because the two would go to the same recipients in the same logical instant, and
/// the cost model charges per broadcast rather than per word — see
/// [`MessageManager::take_broadcast_message`]. Nothing else sets it.
///
/// `saturated` says the sender's ceiling equals its own degree. It rides along on the
/// same justification as `ceiling`: it goes to the same recipients in the same instant,
/// and it is one bit. What it buys is the receiver's right to keep the value across a
/// reset — see `TemporalNode::note_saturation`. Only the exact method sets or reads it.
#[derive(Debug, Clone)]
pub struct Message {
    from: usize,
    to: Option<usize>,
    content: i32,
    ceiling: Option<usize>,
    saturated: bool,
}

impl Message {
    pub fn new(from_: usize, to_: Option<usize>, content_: i32) -> Self {
        Message {
            from: from_,
            to: to_,
            content: content_,
            ceiling: None,
            saturated: false,
        }
    }

    /// A broadcast that carries both a payload and the sender's ceiling. Used only by
    /// the exact method's reset tokens.
    pub fn new_with_ceiling(from_: usize, content_: i32, ceiling_: Option<usize>) -> Self {
        Message {
            from: from_,
            to: None,
            content: content_,
            ceiling: ceiling_,
            saturated: false,
        }
    }

    /// Records that the sender sits at its own degree. Chained onto a constructor rather
    /// than being a parameter of one, so the baseline's and the heuristic's call sites
    /// are untouched and provably still send `saturated: false`.
    pub fn mark_saturated(mut self, saturated_: bool) -> Self {
        self.saturated = saturated_;
        self
    }

    /// Whether the sender said its ceiling equals its degree.
    pub fn saturated(&self) -> bool {
        self.saturated
    }

    /// The sender's ceiling, when the message carries one. `None` means the recipient
    /// learns nothing about the sender's value and must treat it as unknown.
    pub fn ceiling(&self) -> Option<usize> {
        self.ceiling
    }

    pub fn from(&self) -> usize {
        self.from
    }

    pub fn to(&self) -> Option<usize> {
        self.to
    }

    pub fn content(&self) -> i32 {
        self.content
    }
}

/// Holds the pending messages for one algorithm and tallies what they cost.
///
/// Broadcasts and point-to-point messages are queued separately because the
/// simulation drains them in a fixed order, and counted separately because they
/// are not equally expensive — see [`MessageManager::take_point_to_point_message`].
///
/// Both queues are LIFO: messages are taken with `pop`, so within one drain the
/// most recently queued message is delivered first.
#[derive(Debug, Clone)]
pub struct MessageManager {
    broadcast_msgs: Vec<Message>,
    single_msgs: Vec<Message>,
    total_broadcast_messages: usize,
    total_point_messages: usize,
    /// Per-iteration broadcast tally. Currently always empty: the calls that
    /// appended a new slot per iteration are disabled, so `take_broadcast_message`
    /// never finds an entry to increment.
    broadcast_counter_per_iter: Vec<usize>,
}

impl MessageManager {
    pub fn new() -> Self {
        Self {
            total_broadcast_messages: 0,
            total_point_messages: 0,
            broadcast_msgs: vec![],
            single_msgs: vec![],
            broadcast_counter_per_iter: vec![],
        }
    }

    /// Queues a broadcast, which costs exactly one message however many
    /// neighbors end up receiving it.
    pub fn take_broadcast_message(&mut self, message: Option<Message>) {
        if message.is_none() {
            return;
        }

        self.broadcast_msgs.push(message.unwrap());

        self.total_broadcast_messages += 1;

        if let Some(last) = self.broadcast_counter_per_iter.last_mut() {
            *last += 1;
        }
    }

    /// Queues one point-to-point send, charging for it only when it starts a new
    /// sender's batch.
    ///
    /// A node that targets several neighbors in the same round is modelled as
    /// issuing a single multicast rather than one message per recipient, so a run
    /// of consecutive sends from the same source is billed once. Every message is
    /// still queued and delivered individually; only the tally is collapsed.
    ///
    /// This makes the count order-sensitive by design, and is why the adaptive
    /// algorithm's savings are reported against broadcasts.
    pub fn take_point_to_point_message(&mut self, message: Option<Message>) {
        if message.is_none() {
            return;
        }

        let msg = message.unwrap();

        if self.single_msgs.is_empty() || self.single_msgs.last().unwrap().from() != msg.from() {
            self.total_point_messages += 1;
        }

        self.single_msgs.push(msg);
    }

    pub fn get_next_broadcast_message(&mut self) -> Option<Message> {
        self.broadcast_msgs.pop()
    }

    pub fn get_next_single_message(&mut self) -> Option<Message> {
        self.single_msgs.pop()
    }

    pub const fn total_messages(&self) -> usize {
        self.total_broadcast_messages + self.total_point_messages
    }

    pub fn total_point_messages(&self) -> usize {
        self.total_point_messages
    }

    pub fn total_broadcast_messages(&self) -> usize {
        self.total_broadcast_messages
    }

    pub fn increase_single_counter(&mut self) {
        self.total_point_messages += 1;
    }

    pub fn get_total_msg_per_iter(&self) -> Vec<usize> {
        self.broadcast_counter_per_iter.clone()
    }
}
