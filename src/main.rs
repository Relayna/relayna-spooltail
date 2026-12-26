mod access;
#[cfg(feature = "bench-lock-timing")]
mod bench_lock;
#[cfg(feature = "bench-tls")]
mod bench_tls;
mod bridge;
mod claim_wait;
mod cluster;
mod dashboard;
mod feedback;
mod grpc;
mod ha;
mod http_errors;
mod journal;
mod lifecycle;
mod live;
mod operations;
mod packing;
mod partition_index;
mod replica;
mod retention;
mod retire;
mod space;
mod store;
mod stream_members;
mod subscriptions;
mod telemetry;
mod websocket;
mod work;

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{delete, get, post, put},
};
use http_errors::{ApiError, error_body};
use live::Delivery;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    path::Path as DiskPath,
    pin::Pin,
    sync::{Arc, Mutex},
};
use store::{Frame, Position, Prepared, Problem, Store, identifier};
use stream_members::{StreamAccess, StreamMembership, StreamOwnership};
use subscriptions::{DEFAULT_STREAM_BATCH_RECORDS, WorkLease};
use tokio::sync::broadcast::error::RecvError;
use tokio_stream::{Stream, StreamExt};

#[derive(Clone)]
struct Broker {
    leader: Option<Arc<cluster::Leader>>,
    // A pending copy waits for admitted publishers, then pins a consistent
    // prefix before more writes enter. Payload copying runs outside this gate.
    copy_gate: Option<Arc<tokio::sync::RwLock<()>>>,
    telemetry: Arc<telemetry::Telemetry>,
    stop: tokio_util::sync::CancellationToken,
    sockets: tokio_util::task::TaskTracker,
    store: Arc<Mutex<Store>>,
    history_reader: Arc<tokio::sync::Semaphore>,
}

impl Broker {
    fn new(store: Store) -> Self {
        Self {
            leader: None,
            copy_gate: store.ha.as_ref().map(|_| Arc::default()),
            telemetry: Arc::default(),
            stop: Default::default(),
            sockets: Default::default(),
            store: Arc::new(Mutex::new(store)),
            history_reader: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }

    // Store::page already serializes on the store mutex. Queue competing pages
    // asynchronously so they do not occupy blocking threads needed by appends.
    async fn history_page(
        &self,
        fetch: impl FnOnce(&mut Store) -> Result<Vec<store::Record>> + Send + 'static,
    ) -> Result<Vec<store::Record>> {
        let permit = self.history_reader.clone().acquire_owned().await?;
        self.run(move |s| {
            // A disconnected caller can leave an already running read behind.
            let _permit = permit;
            fetch(s)
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.blocking(false, move |b| {
            let store = &b.store;
            with_store(store, |store| {
                store.ensure_readable()?;
                f(store)
            })
        })
        .await
    }
    async fn move_task(&self, task: String, from: u32, to: u32) -> Result<()> {
        self.blocking(false, move |b| {
            let store = &b.store;
            let (journal, grouped) = with_store(store, |s| {
                Ok::<_, anyhow::Error>((s.journal(from)?, s.groups_journal_sync()))
            })?;
            // Grouped appends may need the journal again to sync. The metadata
            // lock and in-flight marker fence their ownership changes directly.
            let _writer = (!grouped).then(|| journal.blocking_lock());
            with_idle_task(store, &task, |s| s.move_task(&task, from, to))
        })
        .await
    }
}

type Reply<T = Value> = Result<Json<T>, ApiError>;
type Parts = Path<(String, String)>;

#[derive(Default, Deserialize)]
struct Resume {
    after: Option<String>,
}
#[derive(Deserialize)]
struct AppendQuery {
    owner_service: Option<String>,
}

async fn append(
    State(b): State<Broker>,
    Path(topic): Path<String>,
    Query(q): Query<AppendQuery>,
    Json(event): Json<Value>,
) -> Reply {
    Ok(Json(json!(
        publish(b, topic, event, None, q.owner_service).await?
    )))
}

fn with_store<T>(store: &Mutex<Store>, f: impl FnOnce(&mut Store) -> T) -> T {
    #[cfg(feature = "bench-lock-timing")]
    return bench_lock::run(store, f);
    #[cfg(not(feature = "bench-lock-timing"))]
    f(&mut store.lock().expect("store mutex poisoned"))
}

fn with_idle_task<T>(
    store: &Mutex<Store>,
    task: &str,
    operation: impl FnOnce(&mut Store) -> Result<T>,
) -> Result<T> {
    let mut store = store.lock().expect("store mutex poisoned");
    if let Some(split) = &store.split {
        let ready = split.ready.clone();
        while store.is_appending(task)? {
            store.ensure_writable()?;
            store = ready.wait(store).expect("store mutex poisoned");
        }
    }
    operation(&mut store)
}

async fn publish(
    b: Broker,
    topic: String,
    event: Value,
    lease: Option<WorkLease>,
    owner_service: Option<String>,
) -> Result<Position> {
    if let Some(service) = owner_service.as_deref() {
        identifier(service)?;
    }
    publish_frame(b, Frame::new(topic, event, lease)?, owner_service, None).await
}

enum TaskIntent {
    Cancellation(TaskTarget),
    Control(TaskTarget),
}

struct TaskTarget {
    task_topic: String,
    status_topic: String,
}

impl TaskTarget {
    fn check(&self, store: &Store, task: &str, intent: &Frame) -> Result<()> {
        let floor = store.floor(&self.task_topic)?;
        if !store.has_task_records_after(&self.task_topic, task, floor - 1)? {
            return Err(Problem::Missing.into());
        }
        // A retry can recover its receipt even if the worker has since finished.
        if store.existing_event(intent)?.is_some() {
            return Ok(());
        }
        match store.latest(&self.status_topic, task) {
            Ok(record) if store::terminal_status(&record.event) => {
                Err(Problem::Conflict("task is already terminal".into()).into())
            }
            Ok(_) => Ok(()),
            Err(error) if matches!(error.downcast_ref::<Problem>(), Some(Problem::Missing)) => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

async fn publish_frame(
    b: Broker,
    mut frame: Frame,
    owner_service: Option<String>,
    intent: Option<TaskIntent>,
) -> Result<Position> {
    let started = std::time::Instant::now();
    let permit = match &b.copy_gate {
        Some(gate) => Some(gate.clone().read_owned().await),
        None => None,
    };
    b.blocking(true, move |b| {
        let _permit = permit;
        let task = frame.key()?.0.to_owned();
        let cancellation = matches!(intent, Some(TaskIntent::Cancellation(_)));
        let mut admission = None;
        let position = loop {
            let ticket = with_store(&b.store, |store| {
                if intent.is_some() {
                    // A request for an unknown task must not pick its initial partition.
                    store.task_partition(&task)?;
                }
                if !cancellation
                    && (store.space.reserve > 0 || store.space.limit > 0)
                    && frame.completion.is_none()
                    && store.existing_event(&frame)?.is_none()
                {
                    store.admit_disk_write(0, false)?;
                }
                let ticket = store.writer_ticket(&task, owner_service.as_deref())?;
                if !cancellation && frame.completion.is_none() && admission.is_none() {
                    admission = store.admit_service_publish(&task, &frame)?;
                }
                Ok::<_, anyhow::Error>(ticket)
            })?;
            let partition = ticket.placement.partition;
            // Ownership can change while queued. Check both partition and epoch
            // under the metadata lock before marking this task in flight.
            // FIFO admission keeps fresh requests from passing older waiters.
            let mut journal = ticket.journal.blocking_lock();
            let prepared = with_store(&b.store, |store| {
                if store.route_for(&task, owner_service.as_deref())? != ticket.placement {
                    return Ok(None);
                }
                if ticket.grouped && store.is_appending(&task)? {
                    return Ok(None);
                }
                if let Some(TaskIntent::Cancellation(target) | TaskIntent::Control(target)) =
                    &intent
                {
                    // Other writes for this task must wait for the intent to commit.
                    target.check(store, &task, &frame)?;
                }
                if let Some(TaskIntent::Cancellation(target)) = &intent {
                    store.check_effect_unreserved(&target.task_topic, &task)?;
                }
                if let Some(TaskIntent::Control(target)) = &intent {
                    store.check_feedback_admission(&task, &target.task_topic, &frame)?;
                }
                store.prepare_append(&mut frame, partition).map(Some)
            })?;
            match prepared {
                None => {
                    drop(journal);
                    let grouped = ticket.grouped;
                    drop(ticket);
                    if grouped {
                        with_idle_task(&b.store, &task, |_| Ok(()))?;
                    }
                }
                Some(Prepared::Duplicate(position)) => break position,
                Some(Prepared::Write(body)) if ticket.grouped => {
                    let frame = Arc::new(frame);
                    let staged = journal.stage_append(frame.clone(), partition, &body);
                    drop(body);
                    drop(journal);
                    let write = staged.and_then(|staged| {
                        // A leader queues behind any publishers already waiting.
                        // One sync covers their staged writes as well as its own.
                        if staged.leader {
                            ticket.journal.blocking_lock().flush_staged()?;
                        }
                        staged.wait()
                    });
                    break finish_publish(b, &frame, partition, write, started)?;
                }
                Some(Prepared::Write(body)) => {
                    let write = journal.append(&frame, partition, &body);
                    break finish_publish(b, &frame, partition, write, started)?;
                }
            }
        };
        Ok(position)
    })
    .await
}
fn finish_publish(
    b: &Broker,
    frame: &Frame,
    partition: u32,
    write: Result<journal::Address>,
    started: std::time::Instant,
) -> Result<Position> {
    let successful = |store: &mut Store, write| -> Result<Position> {
        let position = store.finish_append(frame, partition, write)?;
        if let Some(activity) = &mut store.activity {
            activity.publish(started.elapsed());
        }
        Ok(position)
    };
    let Some(offset) = frame.offset else {
        return with_store(&b.store, |store| successful(store, write));
    };
    let mut store = b.store.lock().expect("store mutex poisoned");
    let ready = store
        .split
        .as_ref()
        .expect("partitioned writer without index")
        .ready
        .clone();
    if write.is_ok() {
        store = ready
            .wait_while(store, |s| !s.can_publish(offset))
            .expect("store mutex poisoned");
    }
    let result = successful(&mut store, write);
    ready.notify_all();
    result
}
async fn latest(State(b): State<Broker>, Path((topic, task)): Parts) -> Reply<store::Record> {
    Ok(Json(b.run(move |s| s.latest(&topic, &task)).await?))
}
async fn history(
    State(b): State<Broker>,
    Path((topic, task)): Parts,
    Query(q): Query<Resume>,
) -> Reply<Vec<store::Record>> {
    Ok(Json(
        b.history_page(move |s| {
            s.page(&topic, &task, s.resolve(&topic, &task, q.after.as_deref())?)
        })
        .await?,
    ))
}

fn failure(error: anyhow::Error) -> Arc<Delivery> {
    let (_, kind, data) = error_body(&error);
    Delivery::new(kind, &data)
}

type Feed = Pin<Box<dyn Stream<Item = Arc<Delivery>> + Send>>;
fn feed(b: Broker, topic: String, task: String, after: Option<String>) -> Feed {
    Box::pin(async_stream::stream! {
        let scope = (topic.clone(), task.clone());
        let start = b.run(move |s| {
            let position = s.resolve(&scope.0, &scope.1, after.as_deref())?;
            let replay = s.has_task_records_after(&scope.0, &scope.1, position)?;
            // Atomic completion ends a worker's task. A status sent by a
            // standalone publisher can still be followed by another event.
            let finished = after.is_some() && !replay && s.is_completion(position)?;
            let live = (!finished).then(|| s.live.subscribe(&scope.0, &scope.1));
            Ok((position, replay, live))
        }).await;
        let (mut position, mut replay, live) = match start {
            Ok(start) => start,
            Err(error) => { yield failure(error); return; }
        };
        yield Delivery::new("ready", &json!({}));
        let Some((channel, mut receiver)) = live else { return; };
        loop {
            if b.stop.is_cancelled() { return; }
            if replay {
                let scope = (topic.clone(), task.clone());
                let page = match b.history_page(move |s| s.page(&scope.0, &scope.1, position)).await {
                    Ok(page) => page,
                    Err(error) => { yield failure(error); return; }
                };
                // A short page covers all commits through the query snapshot.
                replay = page.len() == store::PAGE_SIZE as usize;
                for record in page {
                    position = record.offset;
                    let delivery = Delivery::new("status", &record.event);
                    let terminal = delivery.terminal;
                    yield delivery;
                    if terminal { return; }
                }
                if replay { continue; }
            }
            let notice = tokio::select! {
                _ = b.stop.cancelled() => return,
                notice = receiver.recv() => notice,
            };
            match notice {
                Ok((offset, _)) if offset <= position => continue,
                Ok((offset, delivery)) if channel.can_deliver_after(position) => {
                    // Local append wakes this channel before the blocking writer
                    // releases its quorum gate. Wait for that commit before yield.
                    if b.leader.is_some() && b.run(|_| Ok(())).await.is_err() { return; }
                    position = offset;
                    let terminal = delivery.terminal;
                    yield delivery;
                    if terminal { return; }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {
                    // Register for new commits before reading the missing interval.
                    receiver = receiver.resubscribe();
                    replay = true;
                }
                Err(RecvError::Closed) => return,
            }
        }
    })
}

async fn sse(
    State(b): State<Broker>,
    Path((topic, task)): Parts,
    headers: HeaderMap,
    Query(q): Query<Resume>,
) -> Result<Response, ApiError> {
    let after = match headers.get("last-event-id") {
        Some(v) => Some(
            std::str::from_utf8(v.as_bytes())
                .map_err(|_| anyhow::Error::from(Problem::Invalid("invalid Last-Event-ID".into())))?
                .to_owned(),
        ),
        None => q.after,
    };
    let events = feed(b, topic, task, after).map(|d| {
        let mut event = Event::default().event(d.kind).data(d.data.get());
        if let Some(id) = &d.id {
            event = event.id(id)
        }
        Ok::<_, Infallible>(event)
    });
    Ok(Sse::new(events)
        .keep_alive(KeepAlive::default())
        .into_response())
}

async fn stats(State(b): State<Broker>) -> Reply {
    Ok(Json(
        serde_json::to_value(b.stats().await?).map_err(anyhow::Error::from)?,
    ))
}

#[derive(Deserialize)]
struct ClaimArgs {
    #[serde(default)]
    wait_ms: u32,
    lease_ms: i64,
    partition: Option<u32>,
}
#[derive(Deserialize)]
struct Settlement {
    offset: i64,
    generation: i64,
    action: String,
    #[serde(default)]
    delay_ms: i64,
    reason: Option<String>,
}
#[derive(Deserialize)]
struct Completion {
    offset: i64,
    generation: i64,
    status_topic: String,
    event: Value,
    finalization_id: Option<String>,
}
#[derive(Deserialize)]
struct CancellationTopics {
    status_topic: String,
    cancel_topic: String,
}
#[derive(Deserialize)]
struct Commit {
    offset: i64,
}
async fn claim(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Json(q): Json<ClaimArgs>,
) -> Reply {
    Ok(Json(json!(
        b.claim_work(topic, group, q.lease_ms, q.partition, q.wait_ms)
            .await?
    )))
}

#[derive(Deserialize)]
struct WorkStatsQuery {
    partition: Option<u32>,
    owner_service: Option<String>,
}

async fn register_queue(State(b): State<Broker>, Path((topic, group)): Parts) -> Reply {
    Ok(Json(
        b.run(move |s| {
            let created = s.register_queue(&topic, &group)?;
            Ok(json!({"topic":topic, "group":group, "created":created}))
        })
        .await?,
    ))
}

async fn unregister_queue(State(b): State<Broker>, Path((topic, group)): Parts) -> Reply {
    Ok(Json(
        b.run(move |s| {
            let removed = s.unregister_queue(&topic, &group)?;
            Ok(json!({"topic":topic, "group":group, "removed":removed}))
        })
        .await?,
    ))
}

async fn work_stats(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Query(q): Query<WorkStatsQuery>,
) -> Result<Json<work::WorkStats>, ApiError> {
    Ok(Json(
        b.run(move |s| s.work_stats(&topic, &group, q.partition, q.owner_service.as_deref()))
            .await?,
    ))
}
async fn settle(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Json(q): Json<Settlement>,
) -> Reply {
    b.run(move |s| s.apply_settlement(&topic, &group, &q))
        .await?;
    Ok(Json(json!({"ok":true})))
}

#[derive(Deserialize)]
struct DeadLetterPageQuery {
    after: Option<i64>,
    limit: Option<u32>,
}

async fn list_dead_letters(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Query(q): Query<DeadLetterPageQuery>,
) -> Reply {
    let entries = b
        .run(move |s| {
            s.list_dead_letters(
                &topic,
                &group,
                q.after.unwrap_or_default(),
                q.limit.unwrap_or(DEFAULT_STREAM_BATCH_RECORDS),
            )
        })
        .await?;
    Ok(Json(json!(entries)))
}

async fn get_dead_letter(
    State(b): State<Broker>,
    Path((topic, group, offset)): Path<(String, String, i64)>,
) -> Reply {
    let entry = b
        .run(move |s| s.dead_letter(&topic, &group, offset))
        .await?;
    Ok(Json(json!(entry)))
}

#[derive(Deserialize)]
struct Redrive {
    generation: i64,
}

async fn redrive_dead_letter(
    State(b): State<Broker>,
    Path((topic, group, offset)): Path<(String, String, i64)>,
    Json(q): Json<Redrive>,
) -> Reply {
    b.run(move |s| s.redrive_dead_letter(&topic, &group, offset, q.generation))
        .await?;
    Ok(Json(json!({"ok":true})))
}

async fn complete(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Json(q): Json<Completion>,
) -> Reply {
    let lease = WorkLease {
        topic,
        group,
        offset: q.offset,
        generation: q.generation,
    };
    Ok(Json(json!(
        complete_work(b, lease, q.status_topic, q.event, q.finalization_id).await?
    )))
}

async fn complete_work(
    broker: Broker,
    lease: WorkLease,
    status_topic: String,
    event: Value,
    finalization_id: Option<String>,
) -> Result<Position> {
    if let Some(id) = finalization_id.as_deref() {
        identifier(id)?;
    }
    let mut frame = Frame::new(status_topic, event, Some(lease))?;
    frame.finalization_id = finalization_id;
    publish_frame(broker, frame, None, None).await
}

async fn request_cancellation(
    b: Broker,
    task_topic: String,
    task_id: String,
    topics: CancellationTopics,
) -> Result<Position> {
    identifier(&task_topic)?;
    identifier(&topics.status_topic)?;
    if task_topic == topics.status_topic
        || task_topic == topics.cancel_topic
        || topics.status_topic == topics.cancel_topic
    {
        return Err(Problem::Invalid("cancellation requires three distinct topics".into()).into());
    }
    let intent = Frame::new(
        topics.cancel_topic,
        json!({"task_id": task_id, "event_id": "cancel"}),
        None,
    )?;
    let target = TaskTarget {
        task_topic,
        status_topic: topics.status_topic,
    };
    publish_frame(b, intent, None, Some(TaskIntent::Cancellation(target))).await
}

async fn cancel_task(
    State(b): State<Broker>,
    Path((task_topic, task_id)): Parts,
    Json(topics): Json<CancellationTopics>,
) -> Result<(StatusCode, Json<Position>), ApiError> {
    let receipt = request_cancellation(b, task_topic, task_id, topics).await?;
    Ok((StatusCode::ACCEPTED, Json(receipt)))
}

#[derive(Deserialize)]
struct PartitionQuery {
    partition: Option<u32>,
}

#[derive(Deserialize)]
struct StreamAccessQuery {
    partition: Option<u32>,
    member_epoch: Option<i64>,
    assignment_epoch: Option<i64>,
}

impl StreamAccessQuery {
    fn access(self) -> Result<StreamAccess> {
        let ownership = match (self.member_epoch, self.assignment_epoch) {
            (Some(member_epoch), Some(assignment_epoch)) => Some(StreamOwnership {
                member_epoch,
                assignment_epoch,
            }),
            (None, None) => None,
            _ => {
                return Err(
                    Problem::Invalid("both stream ownership epochs are required".into()).into(),
                );
            }
        };
        Ok(StreamAccess {
            partition: self.partition,
            ownership,
        })
    }
}

#[derive(Deserialize)]
struct JoinStreamGroup {
    member_id: String,
    lease_ms: i64,
}

async fn join_stream_group(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Json(q): Json<JoinStreamGroup>,
) -> Result<Json<StreamMembership>, ApiError> {
    Ok(Json(
        b.run(move |s| s.join_stream_group(&topic, &group, &q.member_id, q.lease_ms))
            .await?,
    ))
}

async fn heartbeat_stream_group(
    State(b): State<Broker>,
    Path((topic, group, member)): Path<(String, String, i64)>,
) -> Result<Json<StreamMembership>, ApiError> {
    Ok(Json(
        b.run(move |s| s.heartbeat_stream_group(&topic, &group, member))
            .await?,
    ))
}

async fn leave_stream_group(
    State(b): State<Broker>,
    Path((topic, group, member)): Path<(String, String, i64)>,
) -> Reply {
    b.run(move |s| s.leave_stream_group(&topic, &group, member))
        .await?;
    Ok(Json(json!({"ok":true})))
}

async fn stream_lag(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Query(q): Query<PartitionQuery>,
) -> Result<Json<subscriptions::StreamLag>, ApiError> {
    Ok(Json(
        b.run(move |s| s.stream_lag(&topic, &group, q.partition))
            .await?,
    ))
}

async fn next(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Query(q): Query<StreamAccessQuery>,
) -> Reply {
    let access = q.access()?;
    Ok(Json(json!(
        b.run(move |s| s.group_next(&topic, &group, access)).await?
    )))
}
async fn commit(
    State(b): State<Broker>,
    Path((topic, group)): Parts,
    Query(scope): Query<StreamAccessQuery>,
    Json(q): Json<Commit>,
) -> Reply {
    let access = scope.access()?;
    b.run(move |s| s.commit(&topic, &group, q.offset, access))
        .await?;
    Ok(Json(json!({"ok":true})))
}

async fn partitions(State(b): State<Broker>) -> Reply {
    let partitions = b.run(|s| Ok(s.partition_ids())).await?;
    Ok(Json(json!({"partitions": partitions})))
}

async fn ensure_partition(State(b): State<Broker>, Path(id): Path<u32>) -> Reply {
    b.run(move |s| s.ensure_partition(id)).await?;
    Ok(Json(json!({"partition": id})))
}

#[derive(Deserialize)]
struct TaskMove {
    from_partition: u32,
    to_partition: u32,
}

async fn task_partition(State(b): State<Broker>, Path(task): Path<String>) -> Reply {
    let partition = b.run(move |s| s.task_partition(&task)).await?;
    Ok(Json(json!({"partition": partition})))
}

async fn move_task(
    State(b): State<Broker>,
    Path(task): Path<String>,
    Json(q): Json<TaskMove>,
) -> Reply {
    b.move_task(task, q.from_partition, q.to_partition).await?;
    Ok(Json(json!({"partition": q.to_partition})))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ServicePartitions {
    Partition(u32),
    Pool(Vec<u32>),
}

fn read_service_rules(store: &mut Store) -> Result<()> {
    let rules = match std::env::var("SPOOLTAIL_SERVICE_PARTITIONS") {
        Ok(rules) => rules,
        Err(std::env::VarError::NotPresent) => return Ok(()),
        Err(error) => return Err(error).context("read SPOOLTAIL_SERVICE_PARTITIONS"),
    };
    let rules: std::collections::BTreeMap<String, ServicePartitions> = serde_json::from_str(&rules)
        .context("SPOOLTAIL_SERVICE_PARTITIONS must map each service to a partition ID or array of partition IDs")?;
    store.configure_service_partitions(
        rules
            .into_iter()
            .map(|(name, rule)| {
                let pool = match rule {
                    ServicePartitions::Partition(id) => vec![id],
                    ServicePartitions::Pool(pool) => pool,
                };
                (name, pool)
            })
            .collect(),
    )
}

const USAGE: &str = "Usage: spooltail [--help | --version | standby | cluster-init CONFIG | cluster CONFIG | cluster-status CONFIG | cluster-ready CONFIG | ha-init CLUSTER | ha CLUSTER | restore-ha CLUSTER SNAPSHOT SHA256 MAX_AGE_SECS --source-fenced | restore SNAPSHOT SHA256 | expire-before TOPIC FIRST_OFFSET]";

const HELP: &str = "Start the single-node broker by running spooltail with no arguments.

Commands
  -h, --help                       Show this help without opening broker storage
  -V, --version                    Print the broker version
  standby                          Wait for the active writer to exit, then take over
  cluster-init CONFIG              Initialize an empty voter directory
  cluster CONFIG                   Join a three-member quorum, serve if elected
  cluster-ready CONFIG             Check recent synchronization of this voter
  cluster-status CONFIG            Query all voter ballots and accepted sequences
  ha-init CLUSTER                  Enroll a protected volume offline
  ha CLUSTER                       Wait for exclusive ownership, recover and serve
  restore-ha CLUSTER SNAPSHOT SHA256 MAX_AGE_SECS --source-fenced
                                   Restore an HA copy after fencing the original writer
  restore SNAPSHOT SHA256          Verify and restore into a new data directory
  expire-before TOPIC FIRST_OFFSET Advance a topic's replay floor while offline

Environment
  SPOOLTAIL_ACCESS_FILE      Tenant, operator and worker keys
  SPOOLTAIL_REPLICA_DIR      Independent directory for snapshots, required for HA
  SPOOLTAIL_REPLICA_INTERVAL_SECS  Seconds between HA copies (default 300)
  SPOOLTAIL_REPLICA_KEEP     Automatic copies retained (default 3)
  SPOOLTAIL_DATA             Persistent directory (default ./data)
  SPOOLTAIL_LISTEN           HTTP, SSE and WebSocket address (default 127.0.0.1:7474)
  SPOOLTAIL_GRPC_LISTEN      Optional gRPC address (TLS enabled by default)
  SPOOLTAIL_GRPC_TLS_CERT    PEM certificate chain
  SPOOLTAIL_GRPC_TLS_KEY     PEM private key
  SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE  Private checkpoint namespace tokens (TLS only)
  SPOOLTAIL_BRIDGE_PROFILES_FILE  Optional service limits, dashboard data and signed wake hooks
  SPOOLTAIL_PACK_SEALED      Set to 1 to compress sealed journal segments
  SPOOLTAIL_DISK_RESERVE_BYTES  Free space reserved for ongoing work (default 0)
  SPOOLTAIL_DISK_LIMIT_BYTES  Volume usage limit for new work (default 0, disabled)
  SPOOLTAIL_RETENTION        JSON topic policies for archive and work retirement
  SPOOLTAIL_DRAIN_SECS       Shutdown grace period in seconds (default 20)
  SPOOLTAIL_REQUEST_LOG      Set to 1 for redacted JSON request logs
  OTEL_EXPORTER_OTLP_TRACES_ENDPOINT  Optional HTTP/protobuf trace endpoint
  SPOOLTAIL_DASHBOARD        Set to 1 to serve /dashboard/ for trusted operators
  SPOOLTAIL_WAKE_DEFERRED    Set to 1 to wake deferred .tasks on .feedback or .cancel

Example
  SPOOLTAIL_DATA=./data spooltail

See README.md for retention, partitioning, gRPC and worker setup.";

fn shutdown_signal() -> Result<impl Future<Output = std::io::Result<()>>> {
    #[cfg(unix)]
    let shutdown = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
            std::io::Result::Ok(())
        }
    };
    #[cfg(not(unix))]
    let shutdown = tokio::signal::ctrl_c();
    Ok(shutdown)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    // Parse commands before opening storage. Even opening a volume can recover
    // journal data, migrate schemas or take the running broker's writer lock.
    let expire = match args.as_slice() {
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{USAGE}\n\n{HELP}");
            return Ok(());
        }
        [flag] if flag == "--version" || flag == "-V" => {
            println!("spooltail {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        [cmd, topic, first] if cmd == "expire-before" => {
            identifier(topic)?;
            let first: i64 = first
                .parse()
                .context("FIRST_OFFSET must be a positive integer")?;
            anyhow::ensure!(first > 0, "FIRST_OFFSET must be a positive integer");
            Some((topic, first))
        }
        [cmd, snapshot, pin] if cmd == "restore" => {
            let dir =
                std::env::var_os("SPOOLTAIL_DATA").context("restore requires SPOOLTAIL_DATA")?;
            return replica::restore(
                DiskPath::new(snapshot),
                pin,
                DiskPath::new(&dir),
                &access::Access::from_env()?,
            );
        }
        [cmd, id, snapshot, pin, age, fence]
            if cmd == "restore-ha" && fence == "--source-fenced" =>
        {
            let dir =
                std::env::var_os("SPOOLTAIL_DATA").context("restore-ha requires SPOOLTAIL_DATA")?;
            return replica::restore_checked(
                DiskPath::new(snapshot),
                pin,
                DiskPath::new(&dir),
                &access::Access::from_env()?,
                Some((
                    ha::cluster(id)?,
                    age.parse().context("invalid MAX_AGE_SECS")?,
                )),
            );
        }
        [cmd, id] if cmd == "ha" || cmd == "ha-init" => {
            ha::cluster(id)?;
            anyhow::ensure!(
                std::env::var_os("SPOOLTAIL_DATA").is_some(),
                "HA requires SPOOLTAIL_DATA"
            );
            None
        }
        [cmd, _]
            if matches!(
                cmd.as_str(),
                "cluster" | "cluster-init" | "cluster-status" | "cluster-ready"
            ) =>
        {
            None
        }
        [cmd] if cmd == "standby" => None,
        [] => None,
        _ => anyhow::bail!("{USAGE}\nRun spooltail --help for configuration and examples."),
    };
    let dir = std::env::var_os("SPOOLTAIL_DATA").unwrap_or_else(|| "data".into());
    let mode = std::env::var("SPOOLTAIL_INDEX_MODE").ok();
    let access = access::Access::from_env()?;
    let replica_dir = std::env::var_os("SPOOLTAIL_REPLICA_DIR");
    let data = DiskPath::new(&dir);
    let mut early_shutdown = None;
    let active = match args.as_slice() {
        [cmd, file]
            if matches!(
                cmd.as_str(),
                "cluster" | "cluster-init" | "cluster-status" | "cluster-ready"
            ) =>
        {
            anyhow::ensure!(
                matches!(cmd.as_str(), "cluster-status" | "cluster-ready")
                    || std::env::var_os("SPOOLTAIL_DATA").is_some(),
                "cluster requires SPOOLTAIL_DATA"
            );
            anyhow::ensure!(
                mode.as_deref().unwrap_or("shared") == "shared",
                "cluster requires shared indexes"
            );
            if cmd != "cluster" {
                cluster::start(cmd, file, data, &access)?;
                return Ok(());
            }
            // A follower can spend its entire life in election. Install the
            // signal handler before starting it, especially as container PID 1.
            // A dedicated thread, like the peer listener, can exit with the
            // process without holding Tokio's blocking pool open on shutdown.
            let mut signal = Box::pin(shutdown_signal()?);
            let (send, recv) = tokio::sync::oneshot::channel();
            let (file, root, keys) = (file.clone(), data.to_path_buf(), access.clone());
            std::thread::spawn(move || {
                let _ = send.send(cluster::start("cluster", &file, &root, &keys));
            });
            let elected = tokio::select! {
                result=&mut signal=>return Ok(result?),
                result=recv=>result??,
            };
            early_shutdown = Some(signal);
            elected
        }
        _ => {
            anyhow::ensure!(
                !data.join("quorum.sqlite").try_exists()?
                    && !data
                        .parent()
                        .is_some_and(|p| p.join("quorum.sqlite").exists()),
                "voter data requires cluster mode"
            );
            None
        }
    };
    let data = active.as_ref().map_or(data, |a| a.workspace.path());
    let mut schedule = None;
    let mut store = match args.as_slice() {
        [cmd, id] if cmd == "ha-init" => {
            let mut store = Store::open_as(data, mode.as_deref(), &access, ha::Mode::Init(id))?;
            return ha::initialize(&mut store, id);
        }
        [cmd, id] if cmd == "ha" => {
            let root = replica_dir
                .as_deref()
                .context("HA requires SPOOLTAIL_REPLICA_DIR")?;
            anyhow::ensure!(
                data.join("index.sqlite").is_file(),
                "HA requires an existing volume"
            );
            schedule = Some(replica::continuous::Schedule::configure(
                DiskPath::new(root),
                data,
                access.clone(),
            )?);
            Store::open_as(data, mode.as_deref(), &access, ha::Mode::Candidate(id))?
        }
        _ => Store::start(
            data,
            mode.as_deref(),
            &access,
            args.first().is_some_and(|arg| arg == "standby"),
        )?,
    };
    if let Some((topic, first)) = expire {
        return store.expire_before(topic, first);
    }
    read_service_rules(&mut store)?;
    work::configure(&mut store)?;
    store.dynamic_placement = match std::env::var("SPOOLTAIL_DYNAMIC_PLACEMENT") {
        Ok(value) if value == "1" => true,
        Ok(value) if value == "0" => false,
        Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("SPOOLTAIL_DYNAMIC_PLACEMENT must be 0 or 1"),
    };
    match std::env::var("SPOOLTAIL_INDEX_BATCH_SIZE") {
        Ok(size) => store.configure_index_batch_size(
            size.parse()
                .context("SPOOLTAIL_INDEX_BATCH_SIZE must be 1..=1024")?,
        )?,
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => return Err(error).context("read SPOOLTAIL_INDEX_BATCH_SIZE"),
    }
    store.space = space::Space::configure()?;
    let audit_topics = retire::audit_topics()?;
    let retention_topics = retention::configure(&mut store, &audit_topics)?;
    let pack_min_age = packing::configure(&mut store)?;
    let retire = retire::configure(&mut store, audit_topics)?;
    let dashboard = operations::enabled()?;
    if dashboard {
        operations::init(&mut store)?;
    }
    if let Some(a) = &active {
        a.leader.activate(&mut store)?;
    }
    let recovered = store.recovered_frames;
    let broker = Broker {
        leader: active.as_ref().map(|a| a.leader.clone()),
        telemetry: Arc::new(telemetry::Telemetry::from_env()?),
        ..Broker::new(store)
    };
    let grace = match std::env::var("SPOOLTAIL_DRAIN_SECS") {
        Ok(value) => value.parse().context("invalid SPOOLTAIL_DRAIN_SECS")?,
        Err(std::env::VarError::NotPresent) => 20,
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        (1..=3600).contains(&grace),
        "SPOOLTAIL_DRAIN_SECS must be 1..=3600"
    );
    if !retention_topics.is_empty() {
        tokio::spawn(retention::run(broker.clone(), retention_topics));
    }
    #[cfg(feature = "bench-transports")]
    if access.tenant().is_some()
        || grpc::SETTINGS
            .iter()
            .any(|name| std::env::var_os(name).is_some())
    {
        anyhow::ensure!(
            [
                "SPOOLTAIL_BENCH_GRPC",
                "SPOOLTAIL_BENCH_UNIX",
                "SPOOLTAIL_BENCH_CERT",
                "SPOOLTAIL_BENCH_KEY"
            ]
            .iter()
            .all(|name| std::env::var_os(name).is_none()),
            "gRPC listener settings cannot be combined with benchmark listener settings",
        );
    }
    #[cfg(feature = "bench-transports")]
    if let Ok(addr) = std::env::var("SPOOLTAIL_BENCH_GRPC") {
        return grpc::serve_benchmark(broker, &addr).await;
    }
    let grpc_listener = grpc::Listener::bind_from_env(broker.clone(), access.clone()).await?;
    if retire {
        tokio::spawn(retire::run(broker.clone()));
    }
    if let Some(min_age) = pack_min_age {
        tokio::spawn(packing::run(broker.clone(), min_age));
    }
    let hooks = broker.run(|s| Ok(bridge::routes(&s.profiles))).await?;
    let app = Router::new()
        .route("/queues", get(operations::queues))
        .route(
            "/topics/{topic}/work/{group}",
            put(register_queue).delete(unregister_queue),
        )
        .route("/topics/{topic}/records", post(append))
        .route("/topics/{topic}/tasks/{task}/latest", get(latest))
        .route("/topics/{topic}/tasks/{task}/history", get(history))
        .route("/topics/{topic}/tasks/{task}/events", get(sse))
        .route("/topics/{topic}/tasks/{task}/cancel", post(cancel_task))
        .route("/topics/{topic}/work/{group}/claim", post(claim))
        .route("/topics/{topic}/work/{group}/stats", get(work_stats))
        .route("/topics/{topic}/work/{group}/settle", post(settle))
        .route(
            "/topics/{topic}/work/{group}/dead-letters",
            get(list_dead_letters),
        )
        .route(
            "/topics/{topic}/work/{group}/dead-letters/{offset}",
            get(get_dead_letter),
        )
        .route(
            "/topics/{topic}/work/{group}/dead-letters/{offset}/redrive",
            post(redrive_dead_letter),
        )
        .route("/topics/{topic}/work/{group}/complete", post(complete))
        .route(
            "/topics/{topic}/work/{group}/seal-feedback",
            post(feedback::seal_http),
        )
        .route("/topics/{topic}/streams/{group}/next", get(next))
        .route("/topics/{topic}/streams/{group}/lag", get(stream_lag))
        .route(
            "/topics/{topic}/streams/{group}/members",
            post(join_stream_group),
        )
        .route(
            "/topics/{topic}/streams/{group}/members/{member}/heartbeat",
            post(heartbeat_stream_group),
        )
        .route(
            "/topics/{topic}/streams/{group}/members/{member}",
            delete(leave_stream_group),
        )
        .route("/topics/{topic}/streams/{group}/commit", post(commit))
        .route("/partitions", get(partitions))
        .route("/partitions/{id}", put(ensure_partition))
        .route("/tasks/{task}/partition", get(task_partition))
        .route("/tasks/{task}/move", post(move_task))
        .route("/metrics", get(telemetry::metrics))
        .route("/stats", get(stats))
        .route("/ws", get(websocket::upgrade));
    let app = if dashboard {
        app.merge(operations::routes()).merge(dashboard::routes())
    } else {
        app
    };
    #[cfg(feature = "bench-lock-timing")]
    let app = app.route("/bench/store-lock", get(bench_lock::snapshot));
    #[cfg(feature = "bench-transports")]
    let app = app.route("/bench/ping", get(|| async { StatusCode::NO_CONTENT }));
    let app = if broker.leader.is_some() {
        app.route("/cluster", get(cluster::inspect))
    } else {
        app
    };
    let app = if schedule.is_some() {
        app.route("/ha", get(ha::inspect))
    } else {
        app
    };
    let app = replica::routes(
        app,
        &access,
        replica_dir.as_deref().map(DiskPath::new),
        data,
    )?;
    // The callback adapter has its own HMAC authority. It needs no operator key.
    let app = access
        .protect(app)
        .merge(hooks)
        .layer(axum::middleware::map_response(
            http_errors::normalize_rejection,
        ))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .layer(axum::middleware::from_fn_with_state(
            (broker.telemetry.clone(), false),
            telemetry::observe,
        ))
        .route("/livez", get(|| async { StatusCode::OK }))
        .route("/readyz", get(telemetry::ready))
        .with_state(broker.clone());
    #[cfg(all(feature = "bench-transports", unix))]
    if let Ok(path) = std::env::var("SPOOLTAIL_BENCH_UNIX") {
        let listener =
            tokio::net::UnixListener::bind(&path).context("bind benchmark Unix socket")?;
        println!("Listening {path} recovered_frames={recovered}");
        axum::serve(listener, app).await?;
        return Ok(());
    }
    let addr = std::env::var("SPOOLTAIL_LISTEN").unwrap_or_else(|_| "127.0.0.1:7474".into());
    #[cfg(feature = "bench-tls")]
    if let Some(files) = bench_tls::identity_files()? {
        return bench_tls::serve_http(app, &addr, files).await;
    }
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .context("bind broker listener")?;
    let shutdown = match early_shutdown {
        Some(signal) => signal,
        None => Box::pin(shutdown_signal()?),
    };
    println!(
        "Listening {} recovered_frames={recovered}",
        listener.local_addr()?
    );
    if let Some(schedule) = schedule {
        tokio::spawn(schedule.run(broker.clone()));
    }
    let stop = broker.stop.clone();
    let http = async {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.clone().cancelled_owned())
            .await
            .context("serve HTTP")
    };
    let servers = async {
        if let Some(grpc) = grpc_listener {
            tokio::try_join!(http, grpc.serve(stop.clone()))?;
        } else {
            http.await?;
        }
        // Upgrades run outside Axum's connection lifetime.
        broker.sockets.close();
        broker.sockets.wait().await;
        Ok(())
    };
    tokio::pin!(servers);
    tokio::select! {
        result = &mut servers => return result,
        result = shutdown => result?,
    }
    stop.cancel();
    eprintln!("Draining broker for up to {grace}s");
    let result = tokio::time::timeout(std::time::Duration::from_secs(grace), servers).await;
    broker.telemetry.flush().await;
    result.context("broker drain deadline exceeded")?
}

#[cfg(test)]
mod tests;
