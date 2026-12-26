//! Wake waiting consumers after a durable change or the next lease/retry deadline.
use crate::{
    Broker, Problem, Store,
    subscriptions::{Claim, now},
};
use anyhow::Result;
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, broadcast, futures::OwnedNotified},
    time::Instant,
};

struct Scope {
    signal: Weak<Notify>,
    expiries: broadcast::Sender<Instant>,
}

type Scopes = HashMap<(String, Option<u32>), Scope>;

#[derive(Default)]
pub(crate) struct ClaimWaiters(HashMap<String, Scopes>);

struct Waiting {
    change: Pin<Box<OwnedNotified>>,
    scope: Weak<Notify>,
    expiries: broadcast::Receiver<Instant>,
}

impl Waiting {
    async fn wait(mut self, mut wake_at: Instant) -> Option<Weak<Notify>> {
        loop {
            tokio::select! {
                biased;
                _ = &mut self.change => return Some(self.scope),
                _ = tokio::time::sleep_until(wake_at) => return None,
                update = self.expiries.recv() => match update {
                    Ok(at) => wake_at = wake_at.min(at),
                    // If we missed a timer update, recheck eligibility under the lock.
                    Err(_) => return None,
                }
            }
        }
    }
}

impl ClaimWaiters {
    pub(crate) fn waiting(&self) -> impl Iterator<Item = (&str, &str, usize)> {
        self.0.iter().flat_map(|(topic, scopes)| {
            scopes.iter().filter_map(move |((group, _), scope)| {
                let n = scope.signal.strong_count();
                (n > 0).then_some((topic.as_str(), group.as_str(), n))
            })
        })
    }

    fn subscribe(&mut self, topic: &str, group: &str, partition: Option<u32>) -> Waiting {
        let key = (group.to_owned(), partition);
        let existing = self
            .0
            .get(topic)
            .and_then(|scopes| scopes.get(&key))
            .and_then(|scope| Some((scope.signal.upgrade()?, scope.expiries.subscribe())));
        let (signal, expiries) = existing.unwrap_or_else(|| {
            self.0.retain(|_, scopes| {
                scopes.retain(|_, scope| scope.signal.strong_count() > 0);
                !scopes.is_empty()
            });
            let signal = Arc::new(Notify::new());
            let (tx, rx) = broadcast::channel(16);
            self.0.entry(topic.to_owned()).or_default().insert(
                key,
                Scope {
                    signal: Arc::downgrade(&signal),
                    expiries: tx,
                },
            );
            (signal, rx)
        });
        let scope = Arc::downgrade(&signal);
        let mut change = Box::pin(signal.notified_owned());
        // Enqueue under the same lock as the empty claim. Two appends before
        // either waiter polls must grant two separate notifications.
        change.as_mut().enable();
        Waiting {
            change,
            scope,
            expiries,
        }
    }

    // Workers skipped by notify_one must still notice the new lease expiring.
    // Advance their local timers without making them run another SQL query.
    fn leased(&self, topic: &str, group: &str, claim: &Claim, quotas: bool, remaining: i64) {
        if self.0.is_empty() {
            return;
        }
        let at = Instant::now() + Duration::from_millis(remaining.max(0) as u64);
        for (name, scopes) in &self.0 {
            if !quotas && name != topic {
                continue;
            }
            for ((consumer, filter), scope) in scopes {
                if quotas || (consumer == group && filter.is_none_or(|p| p == claim.partition)) {
                    let _ = scope.expiries.send(at);
                }
            }
        }
    }

    // Each group owns a separate copy of the work. The partition filter is
    // part of the scope because scoped and unscoped workers may compete.
    pub(crate) fn appended(&self, topic: &str, partition: u32) {
        if let Some(scopes) = self.0.get(topic) {
            for ((_, filter), scope) in scopes {
                if filter.is_none_or(|p| p == partition)
                    && let Some(signal) = scope.signal.upgrade()
                {
                    signal.notify_one();
                }
            }
        }
    }

    // Deadline changes can make multiple timers obsolete, including those
    // for other partitions. Quota releases and moves affect other topics too.
    pub(crate) fn wake(&self, topic: &str) {
        if let Some(scopes) = self.0.get(topic) {
            for signal in scopes.values().filter_map(|scope| scope.signal.upgrade()) {
                signal.notify_waiters();
            }
        }
    }

    pub(crate) fn wake_all(&self) {
        for topic in self.0.keys() {
            self.wake(topic);
        }
    }
}

impl Store {
    fn try_claim(
        &mut self,
        topic: &str,
        group: &str,
        lease_ms: i64,
        partition: Option<u32>,
    ) -> Result<Option<Claim>> {
        let started = Instant::now();
        let result = self.claim(topic, group, lease_ms, partition)?;
        if let Some(claim) = &result {
            // A slow sync can consume even a freshly started lease. Arm
            // sibling timers before reporting the expired attempt to its caller.
            let remaining = claim.lease_until_ms.saturating_sub(now()?);
            self.claim_waiters
                .leased(topic, group, claim, self.work.lease_limits, remaining);
            if remaining <= 0 {
                return Err(Problem::StaleLease("lease expired during claim commit").into());
            }
            if let Some(activity) = &mut self.activity {
                activity.claim(started.elapsed());
            }
        }
        Ok(result)
    }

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
        let reset = match self.profiles.queue(topic, group) {
            Some(profile) => profile.rate_reset(&self.db, topic, since)?,
            None => None,
        };
        let next = next.into_iter().chain(reset).min();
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
    Wait(Waiting, Instant),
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
        let stop = self.stop.clone();
        if wait_ms == 0 {
            return self
                .run(move |s| {
                    if stop.is_cancelled() {
                        Ok(None)
                    } else {
                        s.try_claim(&topic, &group, lease_ms, partition)
                    }
                })
                .await;
        }
        let deadline = Instant::now() + Duration::from_millis(wait_ms.into());
        let mut previous: Option<Weak<Notify>> = None;
        loop {
            let topic = topic.clone();
            let group = group.clone();
            let notified = previous.take();
            let draining = stop.clone();
            let attempt = self
                .run(move |s| {
                    if draining.is_cancelled() {
                        return Ok(ClaimAttempt::Finished(None));
                    }
                    if let Some(scope) = notified
                        && Instant::now() >= deadline
                    {
                        // A queued worker may time out waiting for the lock.
                        // Pass its notification on instead of stranding work.
                        if let Some(signal) = scope.upgrade() {
                            signal.notify_one();
                        }
                        return Ok(ClaimAttempt::Finished(None));
                    }
                    let since = now()?;
                    if let Some(claim) = s.try_claim(&topic, &group, lease_ms, partition)? {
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
                        s.claim_waiters.subscribe(&topic, &group, partition),
                        wake_at,
                    ))
                })
                .await?;
            let (waiting, wake_at) = match attempt {
                ClaimAttempt::Finished(claim) => return Ok(claim),
                ClaimAttempt::Wait(receiver, wake_at) => (receiver, wake_at),
            };
            let wake = tokio::select! {
                _ = stop.cancelled() => return Ok(None),
                wake = waiting.wait(wake_at) => wake,
            };
            if let Some(scope) = wake {
                previous = Some(scope);
            } else if Instant::now() >= deadline {
                return Ok(None);
            } else {
                previous = Some(Weak::new());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Waker};

    fn ready(waiting: &mut Waiting) -> bool {
        waiting
            .change
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    }

    #[tokio::test]
    async fn append_only_wakes_one_per_matching_scope_and_group() {
        let mut list = ClaimWaiters::default();
        let mut first = list.subscribe("jobs", "a", None);
        let mut second = list.subscribe("jobs", "a", None);
        let mut independent = list.subscribe("jobs", "b", None);
        let mut zero = list.subscribe("jobs", "a", Some(0));
        let mut one = list.subscribe("jobs", "a", Some(1));
        let mut other = list.subscribe("other", "a", None);
        list.appended("jobs", 1);
        assert!(ready(&mut first));
        assert!(!ready(&mut second));
        assert!(ready(&mut independent));
        assert!(ready(&mut one));
        assert!(!ready(&mut zero));
        assert!(!ready(&mut other));
        list.wake_all();
        assert!(ready(&mut second));
        assert!(ready(&mut zero));
        assert!(ready(&mut other));
    }

    #[tokio::test]
    async fn cancellation_passes_a_notification_and_bursts_wake_multiple_workers() {
        let mut list = ClaimWaiters::default();
        let cancelled = list.subscribe("jobs", "a", None);
        let mut live = list.subscribe("jobs", "a", None);
        let mut next = list.subscribe("jobs", "a", None);
        list.appended("jobs", 1);
        list.appended("jobs", 1);
        drop(cancelled);
        assert!(ready(&mut live));
        assert!(ready(&mut next));
        drop((live, next));
        let mut other = list.subscribe("other", "b", None);
        assert!(!list.0.contains_key("jobs"));
        assert!(!ready(&mut other));
    }

    #[tokio::test]
    async fn a_sibling_reclaims_work_after_the_winner_expires() -> Result<()> {
        let path = tempfile::tempdir()?;
        let broker = Broker::new(Store::open(path.path())?);
        let mut jobs = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let b = broker.clone();
            jobs.spawn(async move {
                // Allow for a slow commit. This test needs the lease to expire after
                // delivery, while the sibling is still waiting for work.
                b.claim_work("work".into(), "workers".into(), 500, None, 5_000)
                    .await
            });
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if broker
                    .store
                    .lock()
                    .unwrap()
                    .claim_waiters
                    .0
                    .get("work")
                    .is_some_and(|scopes| scopes.values().any(|s| s.signal.strong_count() == 2))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
        broker
            .store
            .lock()
            .unwrap()
            .append("work", serde_json::json!({"task_id":"t","event_id":"a"}))?;
        let mut generations = Vec::new();
        while let Some(res) = jobs.join_next().await {
            generations.push(res??.unwrap().generation);
        }
        generations.sort();
        assert_eq!(generations, [1, 2]);
        Ok(())
    }

    #[test]
    fn expired_commit_is_reported_and_work_is_immediately_reclaimable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path())?;
        let offset = store.append("work", serde_json::json!({"task_id":"t","event_id":"a"}))?;
        store.db.commit_hook(Some(|| {
            std::thread::sleep(Duration::from_millis(15));
            false
        }))?;
        let err = store
            .try_claim("work", "workers", 5, None)
            .err()
            .expect("stale lease");
        assert!(matches!(
            err.downcast_ref::<Problem>(),
            Some(Problem::StaleLease(_))
        ));
        store.db.commit_hook(None::<fn() -> bool>)?;
        let retry = store.try_claim("work", "workers", 30000, None)?.unwrap();
        assert_eq!((retry.record.offset, retry.generation), (offset, 2));
        Ok(())
    }

    #[tokio::test]
    async fn waiting_claims_expire_and_release_their_scopes() -> Result<()> {
        let path = tempfile::tempdir()?;
        let broker = Broker::new(Store::open(path.path())?);
        assert!(
            broker
                .claim_work("work".into(), "workers".into(), 1000, None, 5)
                .await?
                .is_none()
        );
        assert!(
            broker
                .claim_work("work".into(), "workers".into(), 1000, None, 30001)
                .await
                .is_err()
        );
        let store = broker.store.lock().unwrap();
        assert!(
            store.claim_waiters.0["work"]
                .values()
                .all(|entry| entry.signal.strong_count() == 0)
        );
        Ok(())
    }
}
