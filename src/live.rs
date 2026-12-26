//! A short live window for each watched task. The journal supplies replay and overflow.
use crate::store::terminal_status;
use serde_json::{Value, value::RawValue};
use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
};
use tokio::sync::broadcast;

// Each event fits in the journal's 1 MiB frame limit. Only watched tasks own a window.
pub(crate) const LIVE_SLOTS: usize = 8;

pub(crate) struct Delivery {
    pub kind: &'static str,
    pub data: Box<RawValue>,
    pub id: Option<String>,
    pub terminal: bool,
}

impl Delivery {
    pub fn new(kind: &'static str, data: &Value) -> Arc<Self> {
        Arc::new(Self {
            kind,
            data: serde_json::value::to_raw_value(data).expect("JSON value is serializable"),
            id: data["event_id"].as_str().map(str::to_owned),
            terminal: terminal_status(data),
        })
    }
}

type Notice = (i64, Arc<Delivery>);

pub(crate) struct LiveTask {
    sender: broadcast::Sender<Notice>,
    floor: AtomicI64,
    needs_cleanup: Arc<AtomicBool>,
}

impl LiveTask {
    pub fn can_deliver_after(&self, position: i64) -> bool {
        position >= self.floor.load(Ordering::Acquire) - 1
    }
}

impl Drop for LiveTask {
    fn drop(&mut self) {
        self.needs_cleanup.store(true, Ordering::Release);
    }
}

#[derive(Default)]
pub(crate) struct LiveTasks {
    topics: HashMap<String, HashMap<String, Weak<LiveTask>>>,
    needs_cleanup: Arc<AtomicBool>,
}

impl LiveTasks {
    pub fn subscribe(
        &mut self,
        topic: &str,
        task: &str,
    ) -> (Arc<LiveTask>, broadcast::Receiver<Notice>) {
        let existing = self
            .topics
            .get(topic)
            .and_then(|tasks| tasks.get(task))
            .and_then(Weak::upgrade);
        let channel = existing.unwrap_or_else(|| {
            // A burst of new watches should not scan every existing task.
            // Clear before scanning so concurrent drops request another pass.
            if self.needs_cleanup.swap(false, Ordering::Acquire) {
                self.topics.retain(|_, tasks| {
                    tasks.retain(|_, entry| entry.strong_count() > 0);
                    !tasks.is_empty()
                });
            }
            let channel = Arc::new(LiveTask {
                sender: broadcast::channel(LIVE_SLOTS).0,
                // Every new reader resolves its durable cursor before subscribing, under the same lock.
                floor: AtomicI64::new(1),
                needs_cleanup: Arc::clone(&self.needs_cleanup),
            });
            self.topics
                .entry(topic.to_owned())
                .or_default()
                .insert(task.to_owned(), Arc::downgrade(&channel));
            channel
        });
        let receiver = channel.sender.subscribe();
        (channel, receiver)
    }

    pub fn publish(&self, topic: &str, task: &str, offset: i64, event: &Value) {
        if let Some(channel) = self
            .topics
            .get(topic)
            .and_then(|tasks| tasks.get(task))
            .and_then(Weak::upgrade)
        {
            let _ = channel
                .sender
                .send((offset, Delivery::new("status", event)));
        }
    }

    pub fn advance_floor(&self, topic: &str, floor: i64) {
        if let Some(tasks) = self.topics.get(topic) {
            for channel in tasks.values().filter_map(Weak::upgrade) {
                channel.floor.fetch_max(floor, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_keeps_shared_watches_and_prunes_expired_topics() {
        let mut live = LiveTasks::default();
        let first = live.subscribe("status", "T7");
        let second = live.subscribe("status", "T7");
        assert!(Arc::ptr_eq(&first.0, &second.0));
        drop(first);
        assert!(!live.needs_cleanup.load(Ordering::Relaxed));

        let expired = live.subscribe("other", "T7");
        drop(expired);
        assert!(live.needs_cleanup.load(Ordering::Relaxed));
        let third = live.subscribe("status", "T8");
        assert!(!live.topics.contains_key("other"));
        assert!(!live.needs_cleanup.load(Ordering::Relaxed));
        assert_eq!(live.topics["status"].len(), 2);

        drop(second);
        let replacement = live.subscribe("status", "T9");
        assert!(!live.topics["status"].contains_key("T7"));
        assert!(Arc::ptr_eq(&third.0, &live.subscribe("status", "T8").0));
        drop(replacement);
    }
}
