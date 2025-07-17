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

    pub fn content(&self) -> i32 {
        self.content
    }
}

#[derive(Debug, Clone)]
pub struct MessageManager {
    broadcast_msgs: Vec<Message>,
    total_msgs: usize,
}

impl MessageManager {
    pub fn new() -> Self {
        Self {
            total_msgs: 0,
            broadcast_msgs: vec![],
        }
    }

    pub fn take_broadcast_message(&mut self, message: Option<Message>) {
        if message.is_none() {
            return;
        }

        self.broadcast_msgs.push(message.unwrap());

        self.total_msgs += 1;
    }

    pub fn get_next_broadcast_message(&mut self) -> Option<Message> {
        self.broadcast_msgs.pop()
    }

    pub fn total_messages(&self) -> usize {
        self.total_msgs
    }
}
