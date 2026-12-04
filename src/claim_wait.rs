//! Wake waiting consumers after a durable change or the next lease/retry deadline.
use crate::{
    Broker, Problem, Store,
    subscriptions::{Claim, now},
};
use anyhow::Result;
use std::{collections::HashMap, time::Duration};
use tokio::{sync::watch, time::Instant};

#[derive(Default)]
pub(crate) struct ClaimWaiters(HashMap<String, watch::Sender<()>>);

impl ClaimWaiters {
    fn subscribe(&mut self, topic: &str) -> watch::Receiver<()> {
        if let Some(sender) = self.0.get(topic) {
            return sender.subscribe();
        }
        self.0.retain(|_, sender| sender.receiver_count() != 0);
        let (sender, receiver) = watch::channel(());
        self.0.insert(topic.to_owned(), sender);
        receiver
    }

    pub(crate) fn wake(&self, topic: &str) {
        if let Some(sender) = self.0.get(topic) {
            let _ = sender.send(());
        }
    }

    pub(crate) fn wake_all(&self) {
        for sender in self.0.values() {
            let _ = sender.send(());
        }
    }
}

impl Store {
    fn next_claim_timer(&self, topic: &str, group: &str, since: i64) -> Result<Option<i64>> {
        // Use the time from before the empty claim, so expirations during the query
        // cause an immediate recheck. Partition siblings can safely cause an early wake.
        let next: Option<i64> = self
            .db
            .prepare_cached(
                "SELECT MIN(visible_at) FROM leases WHERE topic=?1 AND name=?2
             AND state IN ('retry','pending') AND visible_at>?3",
            )?
            .query_row((topic, group, since), |row| row.get(0))?;
        if !self.work.lease_limits {
            return Ok(next);
        }
        let quota: Option<i64> = self
            .db
            .prepare_cached(
                "SELECT MIN(visible_at) FROM leases WHERE state='pending' AND visible_at>?1",
            )?
            .query_row([since], |row| row.get(0))?;
        Ok(next.into_iter().chain(quota).min())
    }
}

enum ClaimAttempt {
    Finished(Option<Claim>),
    Wait(watch::Receiver<()>, Instant),
}

impl Broker {
    pub(crate) async fn claim_work(
        &self,
        topic: String,
        group: String,
        lease_ms: i64,
        partition: Option<u32>,
        wait_ms: u32,
    ) -> Result<Option<Claim>> {
        if wait_ms > 30_000 {
            return Err(Problem::Invalid("wait_ms must be 0..30000".into()).into());
        }
        if wait_ms == 0 {
            return self
                .run(move |s| s.claim(&topic, &group, lease_ms, partition))
                .await;
        }
        let deadline = Instant::now() + Duration::from_millis(wait_ms.into());
        let mut first = true;
        loop {
            let topic = topic.clone();
            let group = group.clone();
            let attempt = self
                .run(move |s| {
                    if !first && Instant::now() >= deadline {
                        return Ok(ClaimAttempt::Finished(None));
                    }
                    let since = now()?;
                    if let Some(claim) = s.claim(&topic, &group, lease_ms, partition)? {
                        return Ok(ClaimAttempt::Finished(Some(claim)));
                    }
                    // Register under the same mutex as the empty claim and commit notifications.
                    let timer = s.next_claim_timer(&topic, &group, since)?;
                    let wall = now()?;
                    let wake_at = timer.map_or(deadline, |t| {
                        deadline
                            .min(Instant::now() + Duration::from_millis((t - wall).max(0) as u64))
                    });
                    Ok(ClaimAttempt::Wait(
                        s.claim_waiters.subscribe(&topic),
                        wake_at,
                    ))
                })
                .await?;
            let (mut change, wake_at) = match attempt {
                ClaimAttempt::Finished(claim) => return Ok(claim),
                ClaimAttempt::Wait(receiver, wake_at) => (receiver, wake_at),
            };
            first = false;
            let _ = tokio::time::timeout_at(wake_at, change.changed()).await;
            if Instant::now() >= deadline {
                return Ok(None);
            }
        }
    }
}
