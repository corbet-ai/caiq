//! `caiq` CLI: queue a wait, claim the next one that is due, give it back.

use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use serde::de::DeserializeOwned;

use caiq::{Decision, Entry, OrderType, Queue, Reason, State, Zone};

/// Queue: jobs waiting for AI capacity, kept until it is there.
#[derive(Parser)]
#[command(name = "caiq", version)]
struct Cli {
    /// Queue journal (JSONL). Created on the first enqueue.
    #[arg(long, global = true, default_value = "queue.jsonl")]
    queue: PathBuf,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Queue a new wait.
    Enqueue(Box<Enqueue>),
    /// Show what a claim would take now.
    Peek(Clock),
    /// Take the next due entry.
    Claim(Clock),
    /// Give a claimed entry back.
    Release {
        /// Entry to give back.
        #[arg(long)]
        id: String,
        /// Why it waits again; `retry_escalate` raises its level.
        #[arg(long, value_parser = word::<Reason>)]
        reason: Option<Reason>,
        /// Not due before this time, `YYYY-MM-DDTHH:MM:SSZ`.
        #[arg(long)]
        wakeup_at: Option<String>,
        #[command(flatten)]
        clock: Clock,
    },
    /// Give an entry up.
    Cancel {
        /// Entry to cancel.
        #[arg(long)]
        id: String,
        #[command(flatten)]
        clock: Clock,
    },
    /// Wake, put back to sleep or end waits from what the neighbours say now.
    #[command(group(clap::ArgGroup::new("from").required(true).multiple(true)))]
    Reconcile {
        /// Waiting entry the plan is for.
        #[arg(long, requires = "plan", group = "from")]
        id: Option<String>,
        /// `caim match --json` output for that entry's order.
        #[arg(long, requires = "id")]
        plan: Option<PathBuf>,
        /// `caij` journal: waits of ended jobs end.
        #[arg(long, group = "from")]
        jobs: Option<PathBuf>,
        /// The time it is, in epoch seconds (the clock's by default).
        #[arg(long)]
        now: Option<u64>,
        /// Print the changed entries as a JSON array.
        #[arg(long)]
        json: bool,
    },
    /// List every entry as it stands.
    List {
        /// Only entries in this state.
        #[arg(long, value_parser = word::<State>)]
        state: Option<State>,
        /// Print a JSON array.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args)]
struct Clock {
    /// The time it is, in epoch seconds (the clock's by default).
    #[arg(long)]
    now: Option<u64>,
    /// Print the entry as a JSON object.
    #[arg(long)]
    json: bool,
}

impl Clock {
    fn now(&self) -> u64 {
        self.now.unwrap_or_else(caij::now_secs)
    }
}

#[derive(Args)]
struct Enqueue {
    /// Id of the new entry.
    #[arg(long)]
    id: String,
    /// The `caij` job it belongs to.
    #[arg(long)]
    job_id: String,
    /// `caij` journal: the job must be in it and unfinished, and what is not
    /// given here is taken from it.
    #[arg(long)]
    jobs: Option<PathBuf>,
    /// Order to run again (the job id by default).
    #[arg(long)]
    order_id: Option<String>,
    /// Order kind.
    #[arg(long, required_unless_present = "jobs")]
    kind: Option<String>,
    /// Declared tier.
    #[arg(long)]
    tier: Option<String>,
    /// Data zone: public, private or confidential. Where neither this nor the
    /// job names one, it is confidential.
    #[arg(long, value_parser = word::<Zone>)]
    zone: Option<Zone>,
    /// Declared price limit.
    #[arg(long)]
    price_limit: Option<String>,
    /// now-any-tier, this-tier-wait or deadline-then-upgrade.
    #[arg(long = "type", value_parser = word::<OrderType>, required_unless_present = "jobs")]
    order_type: Option<OrderType>,
    /// Higher is claimed first, within one escalation level.
    #[arg(long, default_value_t = 0)]
    priority: u32,
    /// Failed attempts so far.
    #[arg(long, default_value_t = 0)]
    escalation: u32,
    /// capacity_wait, lanes_busy, retry_escalate or cooldown.
    #[arg(long, value_parser = word::<Reason>, default_value = "capacity_wait")]
    reason: Reason,
    /// Not due before this time, `YYYY-MM-DDTHH:MM:SSZ`.
    #[arg(long)]
    wakeup_at: Option<String>,
    #[command(flatten)]
    clock: Clock,
}

/// Read one of the journal's words.
fn word<T: DeserializeOwned>(text: &str) -> Result<T, String> {
    serde_json::from_value(text.into()).map_err(|e| e.to_string())
}

impl Enqueue {
    fn entry(&self) -> Result<Entry> {
        let job = match &self.jobs {
            Some(path) => {
                let job = caij::load_one(path, &self.job_id)?
                    .with_context(|| format!("unknown job {}", self.job_id))?;
                if job.state.is_terminal() {
                    bail!("job {} has ended ({})", job.job_id, job.state.as_str());
                }
                Some(job)
            }
            None => None,
        };
        // The journal writes an undeclared field as an empty string.
        let from_job = |field: fn(&caij::Job) -> &String| {
            job.as_ref().map(field).filter(|v| !v.is_empty()).cloned()
        };
        let kind = self.kind.clone().or_else(|| from_job(|j| &j.kind));
        // The job's zone says where its data may go: it is only ever made stricter.
        let job_zone = from_job(|j| &j.zone)
            .map(|text| word::<Zone>(&text))
            .transpose()
            .map_err(|e| anyhow::anyhow!("job {}: {e}", self.job_id))?;
        if let (Some(given), Some(of_job)) = (self.zone, job_zone)
            && given < of_job
        {
            bail!("--zone is looser than the zone of job {}", self.job_id);
        }
        // Nobody named one: the strictest, never a guess that lets data out.
        let zone = self.zone.or(job_zone).unwrap_or(Zone::Confidential);
        let order_type = match (self.order_type, from_job(|j| &j.order_type)) {
            (Some(order_type), _) => Some(order_type),
            (None, Some(text)) => Some(word(&text).map_err(anyhow::Error::msg)?),
            (None, None) => None,
        };
        let now = self.clock.now();
        Ok(Entry {
            entry_id: self.id.clone(),
            job_id: self.job_id.clone(),
            order_id: self
                .order_id
                .clone()
                .or_else(|| from_job(|j| &j.order_id))
                .unwrap_or_else(|| self.job_id.clone()),
            kind: kind.context("neither --kind nor the job names a kind")?,
            tier: self.tier.clone().or_else(|| from_job(|j| &j.tier)),
            zone,
            price_limit: self
                .price_limit
                .clone()
                .or_else(|| from_job(|j| &j.price_limit)),
            order_type: order_type.context("neither --type nor the job names an order type")?,
            priority: self.priority,
            escalation_level: self.escalation,
            state: State::Waiting,
            reason: self.reason,
            earliest_wakeup_at: self.wakeup_at.clone(),
            enqueued_at: now,
            updated_at: now,
        })
    }
}

fn show(entry: &Entry, json: bool) -> Result<()> {
    let text = if json {
        serde_json::to_string(entry)?
    } else {
        let word = |v: serde_json::Value| v.as_str().unwrap_or_default().to_owned();
        format!(
            "{}  {}  job={}  {}  level={} priority={}",
            entry.entry_id,
            word(serde_json::to_value(entry.state)?),
            entry.job_id,
            word(serde_json::to_value(entry.reason)?),
            entry.escalation_level,
            entry.priority,
        )
    };
    writeln!(std::io::stdout(), "{text}").context("write")
}

/// Print the entry found, or say that none is due.
fn show_due(entry: Option<Entry>, json: bool) -> Result<ExitCode> {
    match entry {
        Some(entry) => show(&entry, json).map(|()| ExitCode::SUCCESS),
        None => bail!("nothing is due"),
    }
}

/// The part of a `caim` match plan that says whether to wait.
#[derive(serde::Deserialize)]
struct Plan {
    decision: Decision,
}

fn show_all(entries: &[Entry], json: bool) -> Result<()> {
    if json {
        writeln!(std::io::stdout(), "{}", serde_json::to_string(entries)?).context("write")
    } else {
        entries.iter().try_for_each(|e| show(e, false))
    }
}

fn run(cli: Cli) -> Result<ExitCode> {
    let queue = Queue::new(cli.queue);
    match cli.command {
        Cmd::Enqueue(new) => {
            let entry = queue.enqueue_with(|| new.entry())?;
            show(&entry, new.clock.json)?;
        }
        Cmd::Peek(clock) => return show_due(queue.peek_at(|| clock.now())?, clock.json),
        Cmd::Claim(clock) => return show_due(queue.claim_at(|| clock.now())?, clock.json),
        Cmd::Release {
            id,
            reason,
            wakeup_at,
            clock,
        } => show(
            &queue.release_at(&id, reason, wakeup_at, || clock.now())?,
            clock.json,
        )?,
        Cmd::Cancel { id, clock } => show(&queue.cancel_at(&id, || clock.now())?, clock.json)?,
        Cmd::Reconcile {
            id,
            plan,
            jobs,
            now,
            json,
        } => {
            let clock = || now.unwrap_or_else(caij::now_secs);
            let mut changed = Vec::new();
            if let Some(path) = jobs {
                changed = queue.end_waits_with(|| {
                    // caij reads a missing journal as empty, which would hide a wrong path.
                    if !path.is_file() {
                        bail!("no job journal at {}", path.display());
                    }
                    Ok((caij::load(&path)?, clock()))
                })?;
            }
            if let (Some(id), Some(path)) = (id, plan)
                && !changed.iter().any(|e| e.entry_id == id)
            {
                let text =
                    std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
                let plan: Plan = serde_json::from_slice(&text)
                    .with_context(|| format!("match plan {}", path.display()))?;
                changed.extend(queue.reconcile_at(&id, &plan.decision, clock)?);
            }
            show_all(&changed, json)?;
        }
        Cmd::List { state, json } => {
            let mut entries = queue.entries()?;
            entries.retain(|e| state.is_none_or(|s| e.state == s));
            show_all(&entries, json)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    run(Cli::parse()).unwrap_or_else(|e| {
        // Nothing is left to tell if stderr is gone.
        let _ = writeln!(std::io::stderr(), "caiq: {e:#}");
        ExitCode::from(1)
    })
}
