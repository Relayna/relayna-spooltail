use crate::{
    args::*,
    client::{Api, Result, id, invalid},
};
use reqwest::{Method, Url};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    path::PathBuf,
};

fn event_json(body: &Option<String>, file: &Option<PathBuf>) -> Result {
    let mut bytes = Vec::new();
    let input = if let Some(file) = file {
        let reader: Box<dyn Read> = if file.as_os_str() == "-" {
            Box::new(io::stdin())
        } else {
            Box::new(File::open(file).map_err(|_| invalid("Unable to open the event file"))?)
        };
        reader
            .take(1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid("Unable to read event JSON"))?;
        bytes.as_slice()
    } else {
        body.as_deref().unwrap_or_default().as_bytes()
    };
    if input.len() > 1024 * 1024 {
        return Err(invalid("Event exceeds 1 MiB"));
    }
    let value: Value =
        serde_json::from_slice(input).map_err(|_| invalid("Expected one JSON event object"))?;
    for field in ["task_id", "event_id"] {
        id(value[field]
            .as_str()
            .ok_or_else(|| invalid("Provide string fields task_id and event_id"))?)?;
    }
    Ok(value)
}

fn option(url: &mut Url, key: &str, value: Option<impl ToString>) {
    if let Some(v) = value {
        url.query_pairs_mut().append_pair(key, &v.to_string());
    }
}

impl Api {
    pub fn queue_page(&self, after: Option<&str>) -> Result {
        let mut url = self.url(&["queues"])?;
        option(&mut url, "after", after);
        match self.send(Method::GET, url, None) {
            Err(e) if e["http_status"] == 404 => {
                // Brokers predating registration only offer opt-in discovery.
                let mut url = self.url(&["dashboard", "api", "queues"])?;
                option(&mut url, "after", after);
                let mut page = self.send(Method::GET, url, None).map_err(|mut e| {
                    if e["http_status"] == 404 {
                        e["error"] = json!("Queue discovery unavailable. Use monitor --queue TOPIC GROUP or update the broker.");
                    }
                    e
                })?;
                page["scope"] = json!("known");
                Ok(page)
            }
            response => response,
        }
    }

    fn work_url(&self, pair: &Pair, action: &str) -> Result<Url> {
        self.url(&["topics", &pair.topic, "work", &pair.group, action])
    }

    fn settle(&self, lease: &Lease, action: &str, delay_ms: u32, reason: Option<&str>) -> Result {
        if reason.is_some_and(|s| s.trim().is_empty() || s.len() > 1024) {
            return Err(invalid("Provide a nonblank reason of up to 1024 bytes"));
        }
        self.send(
            Method::POST,
            self.work_url(&lease.pair, "settle")?,
            Some(json!({
                "action":action,"offset":lease.offset,"generation":lease.generation,
                "delay_ms":delay_ms,"reason":reason
            })),
        )
    }

    pub fn execute(&self, command: &Command) -> Result {
        match command {
            Command::Schema if self.dry_run => Err(invalid("--dry-run is only for writes")),
            Command::Schema => Ok(schema()),
            Command::Doctor => {
                let stats = self.get(&["stats"])?;
                if !stats["free_bytes"].is_u64() {
                    return Err(invalid("Unexpected /stats response. Check --broker"));
                }
                let page = match self.queue_page(None) {
                    Ok(page) => page,
                    Err(e) if e["http_status"] == 404 => Value::Null,
                    Err(e) => return Err(e),
                };
                Ok(
                    json!({"ok":true,"broker":self.base.as_str(),"cli_version":env!("CARGO_PKG_VERSION"),
                    "broker_version":page["version"],"auth":if self.authenticated { "bearer" } else { "none" },"queue_discovery":page["scope"]}),
                )
            }
            Command::Stats => self.get(&["stats"]),
            Command::Partitions => self.get(&["partitions"]),
            Command::Request { path } => self.request(path),
            Command::Monitor { queue, .. } => self.snapshot(queue),
            Command::Queue(Queue::Create(p)) => self.send(
                Method::PUT,
                self.url(&["topics", &p.topic, "work", &p.group])?,
                None,
            ),
            Command::Queue(Queue::Unregister(p)) => self.send(
                Method::DELETE,
                self.url(&["topics", &p.topic, "work", &p.group])?,
                None,
            ),
            Command::Queue(Queue::List { after }) => self.queue_page(after.as_deref()),
            Command::Queue(Queue::Show {
                pair,
                partition,
                owner_service,
            }) => {
                let mut url = self.work_url(pair, "stats")?;
                option(&mut url, "partition", *partition);
                option(&mut url, "owner_service", owner_service.as_ref());
                self.send(Method::GET, url, None)
            }
            Command::Publish {
                topic,
                event,
                owner_service,
            } => {
                let mut url = self.url(&["topics", topic, "records"])?;
                if let Some(owner) = owner_service {
                    id(owner)?;
                }
                option(&mut url, "owner_service", owner_service.as_ref());
                let value = if let Some(message) = &event.message {
                    let task = event.task_id.as_deref().unwrap_or_default();
                    let event_id = event.event_id.as_deref().unwrap_or_default();
                    id(task)?;
                    id(event_id)?;
                    json!({"task_id":task,"event_id":event_id,"message":message})
                } else {
                    event_json(&event.body, &event.file)?
                };
                self.send(Method::POST, url, Some(value))
            }
            Command::Work(work) => match work {
                Work::Claim {
                    pair,
                    lease_ms,
                    wait_ms,
                    partition,
                } => self.send(
                    Method::POST,
                    self.work_url(pair, "claim")?,
                    Some(json!({"lease_ms":lease_ms,"wait_ms":wait_ms,"partition":partition})),
                ),
                Work::Ack(lease) => self.settle(lease, "ack", 0, None),
                Work::Renew { lease, lease_ms } => self.settle(lease, "renew", *lease_ms, None),
                Work::Retry { lease, delay_ms } => self.settle(lease, "retry", *delay_ms, None),
                Work::DeadLetter { lease, reason } => {
                    self.settle(lease, "dead-letter", 0, reason.as_deref())
                }
                Work::Complete {
                    lease,
                    status_topic,
                    body,
                    file,
                    finalization_id,
                } => {
                    id(status_topic)?;
                    let event = event_json(body, file)?;
                    if !matches!(
                        event["status"]
                            .as_str()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .as_str(),
                        "completed" | "failed" | "cancelled"
                    ) {
                        return Err(invalid(
                            "Completion requires status completed, failed or cancelled",
                        ));
                    }
                    self.send(
                        Method::POST,
                        self.work_url(&lease.pair, "complete")?,
                        Some(json!({
                            "offset":lease.offset,"generation":lease.generation,"event":event,
                            "status_topic":status_topic,"finalization_id":finalization_id
                        })),
                    )
                }
            },
            Command::Task(task) => match task {
                Task::Partition { task_id } => self.get(&["tasks", task_id, "partition"]),
                Task::Show { topic, task_id } => {
                    self.get(&["topics", topic, "tasks", task_id, "latest"])
                }
                Task::History {
                    topic,
                    task_id,
                    after,
                } => {
                    let mut url = self.url(&["topics", topic, "tasks", task_id, "history"])?;
                    option(&mut url, "after", after.as_ref());
                    self.send(Method::GET, url, None)
                }
                Task::Inspect { task_id, before } => {
                    id(task_id)?;
                    let mut url = self.url(&["dashboard", "api", "tasks"])?;
                    option(&mut url, "task_id", Some(task_id));
                    option(&mut url, "before", *before);
                    self.send(Method::GET, url, None)
                }
            },
            Command::Dead(dead) => match dead {
                Dead::List { pair, after, limit } => {
                    let mut url = self.work_url(pair, "dead-letters")?;
                    option(&mut url, "after", Some(after));
                    option(&mut url, "limit", Some(limit));
                    self.send(Method::GET, url, None)
                }
                Dead::Show { pair, offset } => self.get(&[
                    "topics",
                    &pair.topic,
                    "work",
                    &pair.group,
                    "dead-letters",
                    &offset.to_string(),
                ]),
                Dead::Redrive(lease) => self.send(
                    Method::POST,
                    self.url(&[
                        "topics",
                        &lease.pair.topic,
                        "work",
                        &lease.pair.group,
                        "dead-letters",
                        &lease.offset.to_string(),
                        "redrive",
                    ])?,
                    Some(json!({"generation":lease.generation})),
                ),
            },
            Command::Lag { pair, partition } => {
                let mut url = self.url(&["topics", &pair.topic, "streams", &pair.group, "lag"])?;
                option(&mut url, "partition", *partition);
                self.send(Method::GET, url, None)
            }
        }
    }
}
