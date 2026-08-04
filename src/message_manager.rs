//! Message queue and the message-cost model used to compare the two algorithms.
//!
//! This module is the accounting layer of the experiment: the simulation is judged
//! almost entirely on how many messages each algorithm needs, so what counts as
//! "one message" is defined here rather than at the call sites.
//!
//! Both algorithms here send nothing but broadcasts, so the model is a single rule —
//! see [`MessageManager::take_broadcast_message`].

/// A single broadcast from one node to all of its current neighbours.
///
/// The recipients are not carried: they are the sender's current neighbours, resolved
/// by the caller from `from`. `content` is the number being announced — a ceiling in
/// both of the places this is constructed.
#[derive(Debug, Clone)]
pub struct Message {
    from: usize,
    content: i32,
}

impl Message {
    pub fn new(from_: usize, content_: i32) -> Self {
        Message {
            from: from_,
            content: content_,
        }
    }

    pub fn from(&self) -> usize {
        self.from
    }

    pub fn content(&self) -> i32 {
        self.content
    }
}

/// Holds the pending broadcasts for one algorithm and tallies what they cost.
///
/// The queue is LIFO: messages are taken with `pop`, so within one drain the most
/// recently queued message is delivered first. Delivery order is immaterial to the
/// answer — every algorithm here drains the queue completely before acting on the
/// result — but it is fixed rather than arbitrary so that a run is reproducible.
#[derive(Debug, Clone, Default)]
pub struct MessageManager {
    broadcast_msgs: Vec<Message>,
    total_broadcast_messages: usize,
}

impl MessageManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queues a broadcast, which costs exactly one message however many neighbours end
    /// up receiving it. This is the entire cost model: it rewards saying one thing to
    /// everybody and penalises many nodes each saying something.
    pub fn take_broadcast_message(&mut self, message: Option<Message>) {
        if let Some(msg) = message {
            self.broadcast_msgs.push(msg);
            self.total_broadcast_messages += 1;
        }
    }

    pub fn get_next_broadcast_message(&mut self) -> Option<Message> {
        self.broadcast_msgs.pop()
    }

    pub const fn total_messages(&self) -> usize {
        self.total_broadcast_messages
    }
}
