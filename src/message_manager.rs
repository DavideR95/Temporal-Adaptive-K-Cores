#![allow(dead_code)]

#[derive(Debug, Clone)]
pub struct Message {
    from: usize,
    to: Option<usize>,
    content: i32,
}

impl Message {
    pub fn new(from_: usize, to_: Option<usize>, content_: i32) -> Self {
        Message {
            from: from_,
            to: to_,
            content: content_,
        }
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

#[derive(Debug, Clone)]
pub struct MessageManager {
    broadcast_msgs: Vec<Message>,
    single_msgs: Vec<Message>,
    total_broadcast_messages: usize,
    total_point_messages: usize,
}

impl MessageManager {
    pub fn new() -> Self {
        Self {
            total_broadcast_messages: 0,
            total_point_messages: 0,
            broadcast_msgs: vec![],
            single_msgs: vec![],
        }
    }

    pub fn take_broadcast_message(&mut self, message: Option<Message>) {
        if message.is_none() {
            return;
        }

        self.broadcast_msgs.push(message.unwrap());

        self.total_broadcast_messages += 1;
    }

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

    pub fn total_messages(&self) -> usize {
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
}
