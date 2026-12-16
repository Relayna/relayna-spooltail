use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    version,
    about,
    after_help = "Examples:
  spooltailctl doctor
  spooltailctl queue create jobs workers
  spooltailctl publish jobs --task-id T7 --event-id queued --message 'Resize image'
  spooltailctl --json monitor --once
  spooltailctl work claim jobs workers --dry-run

Use COMMAND --help for details. Queues are topic/group pairs. Publishing to a
topic makes the record available independently to each work group."
)]
pub struct Cli {
    /// Broker HTTP(S) URL. Credentials in URLs are rejected.
    #[arg(
        long,
        global = true,
        env = "SPOOLTAIL_BROKER",
        hide_env_values = true,
        default_value = "http://127.0.0.1:7474"
    )]
    pub broker: String,
    /// Emit JSON on stdout, including failures. Watch mode emits one object per line.
    #[arg(long, global = true)]
    pub json: bool,
    /// Preview a write locally without sending it. Never makes a network request.
    #[arg(long, global = true)]
    pub dry_run: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Describe commands, parameters and write operations offline
    Schema,
    /// Check broker connectivity, versions and queue discovery
    Doctor,
    /// Watch disk headroom and queues (Ctrl+C to stop)
    Monitor {
        /// Select one or more exact topic/group pairs, even before registration
        #[arg(long, num_args=2, value_names=["TOPIC","GROUP"])]
        queue: Vec<String>,
        /// Print one snapshot and exit
        #[arg(long)]
        once: bool,
        /// Seconds between snapshots
        #[arg(long, default_value_t=2, value_parser=clap::value_parser!(u64).range(1..))]
        interval: u64,
    },
    /// Read the broker's storage and recovery counters
    Stats,
    /// Register, discover and inspect work queues
    #[command(subcommand)]
    Queue(Queue),
    /// Append an event to a topic. Retry with the exact same IDs and content
    #[command(visible_alias = "submit")]
    Publish {
        topic: String,
        #[command(flatten)]
        event: Event,
        /// Set the service responsible for this task
        #[arg(long)]
        owner_service: Option<String>,
    },
    /// Claim work and settle the exact lease returned by the broker
    #[command(subcommand)]
    Work(Work),
    /// Look up a task by ID or replay its events
    #[command(subcommand)]
    Task(Task),
    /// Inspect failures and deliberately requeue a generation
    #[command(subcommand)]
    Dead(Dead),
    /// Show one stream group's checkpoint and lag, without advancing it
    Lag {
        #[command(flatten)]
        pair: Pair,
        #[arg(long)]
        partition: Option<u32>,
    },
    /// List partition IDs
    Partitions,
    /// GET a broker JSON path such as /stats. No redirects or stream reads
    Request { path: String },
}

// Derive the agent reference from the same definitions as --help.
pub fn schema() -> serde_json::Value {
    use clap::CommandFactory;
    use serde_json::json;
    fn describe(command: &clap::Command) -> serde_json::Value {
        let args: Vec<_> = command
            .get_arguments()
            .map(|arg| {
                json!({
                    "name": arg.get_id().as_str(),
                    "flag": arg.get_long().map(|s|format!("--{s}")),
                    "required": arg.is_required_set(),
                    "help": arg.get_help().map(ToString::to_string),
                })
            })
            .collect();
        let children: Vec<_> = command.get_subcommands().map(describe).collect();
        json!({
            "name":command.get_name(),
            "about":command.get_about().map(ToString::to_string),
            "arguments":args,
            "commands":children,
            "writes":matches!(command.get_name(),
                "create"|"unregister"|"publish"|"claim"|"ack"|"renew"|"retry"|"dead-letter"|"complete"|"redrive"),
        })
    }
    describe(&Cli::command())
}

#[derive(Args)]
pub struct Pair {
    pub topic: String,
    pub group: String,
}

#[derive(Subcommand)]
pub enum Queue {
    /// Register this pair durably. Existing retained work remains available
    Create(Pair),
    /// Remove only the registration. Keeps all records, leases and progress
    Unregister(Pair),
    /// List one page of up to 24 queues (use next as --after)
    List {
        #[arg(long)]
        after: Option<String>,
    },
    /// Count outstanding work, including for unregistered pairs
    Show {
        #[command(flatten)]
        pair: Pair,
        #[arg(long)]
        partition: Option<u32>,
        #[arg(long)]
        owner_service: Option<String>,
    },
}

#[derive(Args)]
#[command(group=clap::ArgGroup::new("source").required(true).args(["body","file","message"]))]
pub struct Event {
    /// JSON object with task_id and event_id (use --file - for stdin)
    #[arg(value_name = "JSON")]
    pub body: Option<String>,
    /// Read the entire JSON event from a file, or - for stdin
    #[arg(long, short)]
    pub file: Option<PathBuf>,
    /// Build a simple text event, with --task-id and --event-id
    #[arg(long, short, requires_all=["task_id","event_id"])]
    pub message: Option<String>,
    #[arg(long, requires = "message")]
    pub task_id: Option<String>,
    #[arg(long, requires = "message")]
    pub event_id: Option<String>,
}

#[derive(Subcommand)]
pub enum Task {
    /// Latest event on this topic
    Show { topic: String, task_id: String },
    /// Up to 64 events in order, strictly after the given event ID
    History {
        topic: String,
        task_id: String,
        #[arg(long, value_name = "EVENT_ID")]
        after: Option<String>,
    },
    /// Cross-topic events and leases, newest first (dashboard required)
    Inspect {
        task_id: String,
        #[arg(long, value_name = "OFFSET")]
        before: Option<i64>,
    },
    /// Resolve a task ID to its current partition
    Partition { task_id: String },
}

#[derive(Args)]
pub struct Lease {
    #[command(flatten)]
    pub pair: Pair,
    /// Exact offset from the claim or dead letter
    #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
    pub offset: i64,
    /// Exact generation from that same attempt
    #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
    pub generation: i64,
}

#[derive(Subcommand)]
pub enum Work {
    /// Lease one eligible message. An empty queue returns null
    Claim {
        #[command(flatten)]
        pair: Pair,
        #[arg(long, default_value_t=30000, value_parser=clap::value_parser!(u32).range(1..=3600000))]
        lease_ms: u32,
        #[arg(long, default_value_t=0, value_parser=clap::value_parser!(u32).range(..=30000))]
        wait_ms: u32,
        #[arg(long)]
        partition: Option<u32>,
    },
    /// Acknowledge without appending a status event
    Ack(Lease),
    /// Release work for another attempt
    Retry {
        #[command(flatten)]
        lease: Lease,
        #[arg(long, default_value_t=0, value_parser=clap::value_parser!(u32).range(..=3600000))]
        delay_ms: u32,
    },
    /// Extend a current lease
    Renew {
        #[command(flatten)]
        lease: Lease,
        #[arg(long, value_parser=clap::value_parser!(u32).range(1..=3600000))]
        lease_ms: u32,
    },
    /// Send work to the dead-letter list
    DeadLetter {
        #[command(flatten)]
        lease: Lease,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Atomically acknowledge and append terminal status JSON
    Complete {
        #[command(flatten)]
        lease: Lease,
        #[arg(long)]
        status_topic: String,
        #[arg(long)]
        finalization_id: Option<String>,
        #[arg(
            required_unless_present = "file",
            conflicts_with = "file",
            value_name = "JSON"
        )]
        body: Option<String>,
        /// Read terminal event JSON from a file or stdin (-)
        #[arg(long, short)]
        file: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub enum Dead {
    /// List dead letters after an offset
    List {
        #[command(flatten)]
        pair: Pair,
        #[arg(long,default_value_t=0,value_parser=clap::value_parser!(i64).range(0..))]
        after: i64,
        #[arg(long,default_value_t=32,value_parser=clap::value_parser!(u32).range(1..=64))]
        limit: u32,
    },
    /// Inspect a specific failed message, including its payload
    Show {
        #[command(flatten)]
        pair: Pair,
        #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
        offset: i64,
    },
    /// Requeue only this dead-letter generation
    Redrive(Lease),
}
