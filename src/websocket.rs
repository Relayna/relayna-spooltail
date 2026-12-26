use crate::{
    Broker, Feed, Frame, Position, Problem, TaskIntent, TaskTarget, error_body, feed, identifier,
    publish_frame,
};
use anyhow::Result;
use axum::{
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, Uri, header},
    response::Response,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{future::Future, pin::Pin};
use tokio_stream::{StreamExt, StreamMap};

const MAX_SUBSCRIPTIONS: usize = 32;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Command {
    Subscribe {
        topic: String,
        task_id: String,
        after: Option<String>,
    },
    Unsubscribe {
        topic: String,
        task_id: String,
    },
    SendControl(Control),
}

#[derive(Deserialize)]
struct Control {
    task_topic: String,
    status_topic: String,
    control_topic: String,
    task_id: String,
    feedback_id: String,
    payload: Value,
}

impl Control {
    async fn publish(&self, broker: Broker) -> Result<Position> {
        identifier(&self.task_topic)?;
        identifier(&self.status_topic)?;
        if self.task_topic == self.status_topic
            || self.task_topic == self.control_topic
            || self.status_topic == self.control_topic
        {
            return Err(Problem::Invalid("control requires three distinct topics".into()).into());
        }
        if !self.payload.is_object() {
            return Err(Problem::Invalid("control payload must be a JSON object".into()).into());
        }
        let frame = Frame::new(
            self.control_topic.clone(),
            json!({"task_id":self.task_id, "event_id":self.feedback_id, "payload":self.payload}),
            None,
        )?;
        let target = TaskTarget {
            task_topic: self.task_topic.clone(),
            status_topic: self.status_topic.clone(),
        };
        publish_frame(broker, frame, None, Some(TaskIntent::Control(target))).await
    }

    fn reply(&self, result: Result<Position>) -> Value {
        let mut reply = match result {
            Ok(position) => json!({"type":"control_accepted", "data":position}),
            Err(error) => {
                let (code, _, mut body) = error_body(&error);
                body["type"] = json!("error");
                body["status"] = json!(code.as_u16());
                body
            }
        };
        reply["topic"] = json!(self.control_topic);
        reply["task_id"] = json!(self.task_id);
        reply["feedback_id"] = json!(self.feedback_id);
        reply
    }
}

pub(super) async fn upgrade(
    State(broker): State<Broker>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let can_write = write_origin_allowed(&headers);
    let session_guard = broker.sockets.token();
    upgrade
        .max_message_size(8192)
        .on_upgrade(move |socket| async move {
            let _guard = session_guard;
            session(broker, socket, can_write).await;
        })
}

fn write_origin_allowed(headers: &HeaderMap) -> bool {
    // Browsers can open cross-host sockets. Keep their reads compatible while
    // preventing a page on another host from sending writes to this listener.
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(origin) = origins.next() else {
        return true;
    };
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    origins.next().is_none()
        && origin
            .to_str()
            .ok()
            .and_then(|value| value.parse::<Uri>().ok())
            .is_some_and(|uri| {
                matches!(uri.scheme_str(), Some("http" | "https"))
                    && uri
                        .authority()
                        .is_some_and(|authority| authority.as_str().eq_ignore_ascii_case(host))
            })
}

type Feeds = StreamMap<(String, String), Feed>;
type PendingWrite = Pin<Box<dyn Future<Output = Value> + Send>>;

fn handle_command(
    command: Command,
    broker: &Broker,
    feeds: &mut Feeds,
    can_write: bool,
) -> Result<Option<PendingWrite>> {
    match command {
        Command::Subscribe {
            topic,
            task_id,
            after,
        } => {
            identifier(&topic)?;
            identifier(&task_id)?;
            let key = (topic.clone(), task_id.clone());
            anyhow::ensure!(
                feeds.len() < MAX_SUBSCRIPTIONS || feeds.contains_key(&key),
                "32-subscription limit reached"
            );
            feeds.insert(key, feed(broker.clone(), topic, task_id, after));
        }
        Command::Unsubscribe { topic, task_id } => {
            identifier(&topic)?;
            identifier(&task_id)?;
            feeds.remove(&(topic, task_id));
        }
        Command::SendControl(control) => {
            let broker = broker.clone();
            return Ok(Some(Box::pin(async move {
                if can_write {
                    control.reply(control.publish(broker).await)
                } else {
                    json!({"type":"error", "status":403, "error":"WebSocket write origin does not match the request host",
                           "topic":control.control_topic, "task_id":control.task_id, "feedback_id":control.feedback_id})
                }
            })));
        }
    }
    Ok(None)
}

#[derive(Serialize)]
struct WebSocketDelivery<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    topic: &'a str,
    task_id: &'a str,
    data: &'a serde_json::value::RawValue,
}

async fn session(broker: Broker, mut socket: WebSocket, can_write: bool) {
    let mut feeds = Feeds::new();
    let mut write: Option<PendingWrite> = None;
    loop {
        // Process one incoming write at a time while continuing to send feed events.
        let reply = tokio::select! {
            _ = broker.stop.cancelled(), if write.is_none() => {
                let _ = socket.send(Message::Close(None)).await;
                break;
            }
            message = socket.recv(), if write.is_none() && !broker.stop.is_cancelled() => match message {
                Some(Ok(Message::Text(text))) => match serde_json::from_str(&text)
                    .map_err(anyhow::Error::from)
                    .and_then(|command| handle_command(command, &broker, &mut feeds, can_write))
                {
                    Ok(pending) => { write = pending; continue; }
                    Err(error) => json!({"type":"error","error":error.to_string()}).to_string(),
                },
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Ok(Message::Binary(_))) => json!({"type":"error","error":"expected JSON text"}).to_string(),
                _ => break,
            },
            result = async { write.as_mut().expect("pending WebSocket write").await }, if write.is_some() => {
                write = None;
                result.to_string()
            },
            item = feeds.next(), if !feeds.is_empty() => {
                let Some(((topic,task), delivery)) = item else { continue; };
                serde_json::to_string(&WebSocketDelivery {
                    kind: delivery.kind, topic: &topic, task_id: &task, data: &delivery.data,
                }).expect("delivery contains valid JSON")
            },
        };
        if socket.send(Message::Text(reply.into())).await.is_err() {
            break;
        }
    }
}
