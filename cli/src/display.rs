use crate::args::{Command, Dead, Queue, Task, Work};
use serde_json::Value;
use std::fmt::Write;

fn size(n: &Value) -> String {
    let Some(n) = n.as_u64() else {
        return "—".into();
    };
    let mut v = n as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] {
        if v < 1024. {
            return format!("{v:.1} {unit}");
        }
        v /= 1024.;
    }
    format!("{v:.1} EiB")
}

fn age(ms: &Value) -> String {
    match ms.as_u64() {
        None => "—".into(),
        Some(t) if t < 1000 => format!("{t}ms"),
        Some(t) if t < 60000 => format!("{}s", t / 1000),
        Some(t) if t < 3600000 => format!("{}m", t / 60000),
        Some(t) => format!("{}h", t / 3600000),
    }
}

fn disk(stats: &Value) -> String {
    let mut s = format!(
        "Disk free {}   Reserve {}   Journal {} raw / {} packed",
        size(&stats["free_bytes"]),
        size(&stats["disk_reserve_bytes"]),
        size(&stats["raw_journal_bytes"]),
        size(&stats["packed_journal_bytes"])
    );
    if let (Some(free), Some(reserve)) = (
        stats["free_bytes"].as_u64(),
        stats["disk_reserve_bytes"].as_u64(),
    ) && free < reserve
    {
        s.push_str("\nWARNING  Free disk below reserve");
    }
    s
}

fn queues(page: &Value) -> String {
    let mut out = match page["scope"].as_str() {
        Some("registered") => {
            "Registered queues only · use --queue TOPIC GROUP to monitor other pairs".into()
        }
        Some("selected") => "Selected queues".into(),
        _ => String::from("Known queues"),
    };
    let rows = page["items"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    if rows.is_empty() {
        out.push_str("\nNo queues found. Register one with spooltailctl queue create TOPIC GROUP.");
    }
    let headers = [
        "Topic / group",
        "Depth",
        "Ready",
        "Leased",
        "Delayed",
        "Dead",
        "Retry/m",
        "Oldest",
    ]
    .map(String::from);
    let mut widths = headers.each_ref().map(String::len);
    let table: Vec<_> = rows
        .iter()
        .map(|row| {
            let cols = [
                format!("{} / {}", row["topic"], row["group"]),
                row["queue_depth"].to_string(),
                row["ready"].to_string(),
                row["leased"].to_string(),
                row["delayed"].to_string(),
                row["dead_lettered"].to_string(),
                row["retries_per_minute"].to_string(),
                age(&row["oldest_ready_age_ms"]),
            ];
            for (w, c) in widths.iter_mut().zip(&cols) {
                *w = (*w).max(c.len());
            }
            cols
        })
        .collect();
    let width = std::env::var("COLUMNS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(80);
    if !rows.is_empty() && widths.iter().sum::<usize>() + 14 <= width {
        for row in std::iter::once(headers).chain(table) {
            write!(out, "\n{:<w$}", row[0], w = widths[0]).unwrap();
            for i in 1..8 {
                write!(out, "  {:>w$}", row[i], w = widths[i]).unwrap();
            }
        }
    } else {
        for row in table {
            write!(out, "\n{}", row[0]).unwrap();
            for i in 1..8 {
                if i == 1 || i == 5 {
                    out.push('\n');
                }
                write!(out, "  {} {}", headers[i], row[i]).unwrap();
            }
        }
    }
    if let Some(next) = page["next"].as_str() {
        write!(out, "\nNext cursor (--after)  {next}").unwrap();
    }
    out
}

fn timestamp(ms: &Value) -> String {
    ms.as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S%.3f UTC").to_string())
        .unwrap_or_else(|| "time unknown".to_owned())
}

fn timeline(page: &Value) -> String {
    let mut out = String::new();
    for row in page["items"].as_array().into_iter().flatten() {
        write!(
            out,
            "\n{}  #{}  {}  task {}  event {}",
            timestamp(&row["accepted_at_ms"]),
            row["offset"],
            row["topic"],
            row["task_id"],
            row["event_id"]
        )
        .unwrap();
        if let Some(status) = row["event"]["status"].as_str() {
            write!(out, "  status {status:?}").unwrap();
        }
        for lease in row["leases"].as_array().into_iter().flatten() {
            write!(
                out,
                "\n  {}  {}  {}  generation {}",
                timestamp(&lease["at_ms"]),
                lease["group"],
                lease["state"],
                lease["generation"]
            )
            .unwrap();
            if matches!(lease["state"].as_str(), Some("pending" | "retry"))
                && lease["visible_at_ms"].as_i64().is_some_and(|ms| ms > 0)
            {
                write!(out, "  visible from {}", timestamp(&lease["visible_at_ms"])).unwrap();
            }
        }
    }
    if out.is_empty() {
        return "No matching retained events.".into();
    }
    if let Some(before) = page["next"].as_i64() {
        write!(out, "\nContinue with --before {before}").unwrap();
    }
    out.trim_start().to_owned()
}

pub fn render(command: &Command, v: &Value) -> String {
    match command {
        Command::Task(Task::Inspect { .. }) => timeline(v),
        Command::Doctor => format!(
            "Connected to {}\nCLI {}   Broker {}   Authentication none\nQueue discovery  {}",
            v["broker"].as_str().unwrap_or_default(),
            v["cli_version"].as_str().unwrap_or_default(),
            v["broker_version"].as_str().unwrap_or("unknown"),
            v["queue_discovery"]
                .as_str()
                .unwrap_or("unavailable · use monitor --queue TOPIC GROUP")
        ),
        Command::Monitor { .. } => format!("{}\n\n{}", disk(&v["stats"]), queues(v)),
        Command::Stats => format!("{}\n{v:#}", disk(v)),
        Command::Queue(Queue::List { .. }) => queues(v),
        Command::Queue(Queue::Unregister(_)) => format!(
            "{} {} / {}. Messages and progress are unchanged.",
            if v["removed"] == true {
                "Registration removed for"
            } else {
                "No registration for"
            },
            v["topic"],
            v["group"]
        ),
        Command::Queue(Queue::Create(_)) => format!(
            "{} {} / {}",
            if v["created"] == true {
                "Registered"
            } else {
                "Already registered"
            },
            v["topic"],
            v["group"]
        ),
        Command::Queue(Queue::Show { pair, .. }) => format!(
            "{:?} / {:?}\nDepth {}  Ready {}  Leased {}  Delayed {}  Dead {}\nOldest ready {}  Expired {}  Retries/min {}  Total retries {}",
            pair.topic,
            pair.group,
            v["queue_depth"],
            v["ready"],
            v["leased"],
            v["delayed"],
            v["dead_lettered"],
            age(&v["oldest_ready_age_ms"]),
            v["expired_leases"],
            v["retries_per_minute"],
            v["retries_total"]
        ),
        Command::Publish { .. } | Command::Work(Work::Complete { .. }) => format!(
            "Accepted at offset {} · partition {}",
            v["offset"],
            v["partition"].as_u64().unwrap_or(0)
        ),
        Command::Work(Work::Claim { .. }) if v.is_null() => "No eligible work.".into(),
        Command::Work(Work::Claim { .. }) => format!(
            "Claimed offset {} · generation {} · lease until {}\n{:#}",
            v["record"]["offset"],
            v["generation"],
            timestamp(&v["lease_until_ms"]),
            v["record"]["event"]
        ),
        Command::Work(_) | Command::Dead(Dead::Redrive(_)) if v["ok"] == true => "OK".into(),
        Command::Dead(Dead::List { .. }) if v.as_array().is_some_and(Vec::is_empty) => {
            "No dead letters.".into()
        }
        Command::Partitions => format!("Partitions  {}", v["partitions"]),
        Command::Lag { .. } => format!(
            "Checkpoint {}   Latest offset {}   Lag {}   Retention gap {}",
            v["checkpoint"], v["latest_offset"], v["lag"], v["retention_gap"]
        ),
        _ => format!("{v:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn settled_lease_has_no_visibility_deadline_or_payload() {
        let output = timeline(&json!({"items":[{
            "offset":1, "topic":"jobs","task_id":"T7","event_id":"queued",
            "accepted_at_ms":1704067200123_i64,
            "event":{"message":"private"},
            "leases":[{"group":"workers","state":"done","generation":1,
                "visible_at_ms":0,"at_ms":null,"reason":"private"}]
        }]}));
        assert!(output.contains("2024-01-01 00:00:00.123 UTC"));
        assert!(output.contains("time unknown"));
        assert!(!output.contains("visible"));
        assert!(!output.contains("private"));
    }
}
