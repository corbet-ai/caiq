//! `caiq`: jobs waiting for AI capacity, kept until it is there.
//!
//! An order that finds its offers exhausted, or its lanes busy, is not dropped:
//! it becomes an [`Entry`] in `queue.jsonl` and is claimed again when it is due.
//! The file is an append-only journal of whole entries; the last line of an
//! entry wins. Lines are appended by `caih::append_record`, under
//! `queue.jsonl.lock`; a change that reads before it writes (a claim) also
//! holds `queue.jsonl.txn`, so two callers never claim one entry.
//!
//! This queue holds waits for AI capacity only. Work items, what they depend on
//! and how they land are `cida`'s ledger; jobs are `caij`'s journal.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

pub use cai_m::{Decision, OrderType};
pub use caiz::Zone;

/// Where an entry stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Waiting to be claimed.
    Waiting,
    /// Claimed; it comes back only through [`Queue::release`].
    Dispatched,
    /// Given up.
    Cancelled,
    /// Its job ended while it was queued.
    Expired,
}

/// Why an entry waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// A quota is used up until it resets.
    CapacityWait,
    /// Every lane of its offers is in use: due when woken, not by itself.
    LanesBusy,
    /// An attempt failed; the next one is one level up.
    RetryEscalate,
    /// A provider asked for a pause.
    Cooldown,
}

/// One queued wait, one line of `queue.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// Id of the entry.
    pub entry_id: String,
    /// The `caij` job it belongs to.
    pub job_id: String,
    /// The order to run again.
    pub order_id: String,
    /// Order kind.
    pub kind: String,
    /// Declared tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// Data zone of the order.
    pub zone: Zone,
    /// Declared price limit, copied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_limit: Option<String>,
    /// How the order waits.
    pub order_type: OrderType,
    /// Higher is claimed first, within one escalation level.
    pub priority: u32,
    /// Failed attempts so far; a higher level is claimed first.
    pub escalation_level: u32,
    /// Where it stands.
    pub state: State,
    /// Why it waits.
    pub reason: Reason,
    /// Not due before this time, `YYYY-MM-DDTHH:MM:SSZ`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_wakeup_at: Option<String>,
    /// Epoch seconds it was queued.
    pub enqueued_at: u64,
    /// Epoch seconds of the last change.
    pub updated_at: u64,
}

impl Entry {
    /// Whether it may be claimed at `now`. An entry that waits for a lane and
    /// names no time is due only once something woke it.
    pub fn is_due(&self, now: u64) -> bool {
        if self.state != State::Waiting {
            return false;
        }
        match &self.earliest_wakeup_at {
            Some(at) => epoch(at).is_some_and(|at| at <= now),
            None => self.reason != Reason::LanesBusy,
        }
    }

    fn validate(&self) -> Result<()> {
        for (field, value) in [
            ("entry_id", &self.entry_id),
            ("job_id", &self.job_id),
            ("order_id", &self.order_id),
        ] {
            let ok = !value.is_empty()
                && value.len() <= 128
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
            if !ok {
                bail!("{field} must be 1 to 128 of [A-Za-z0-9._-]");
            }
        }
        if self.kind.is_empty()
            || self.kind.starts_with('-')
            || !self
                .kind
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            bail!("kind must be lowercase letters, digits and hyphens");
        }
        for (field, value) in [("tier", &self.tier), ("price_limit", &self.price_limit)] {
            if let Some(value) = value
                && (value.is_empty()
                    || value.len() > 64
                    || !value.bytes().all(|b| b.is_ascii_graphic()))
            {
                bail!("{field} must be 1 to 64 visible ASCII characters without whitespace");
            }
        }
        if let Some(at) = &self.earliest_wakeup_at
            && epoch(at).is_none()
        {
            bail!("earliest_wakeup_at {at:?} is not a UTC time, YYYY-MM-DDTHH:MM:SSZ");
        }
        Ok(())
    }
}

/// The epoch seconds of a UTC time written `YYYY-MM-DDTHH:MM:SS[.f]Z`.
pub fn epoch(at: &str) -> Option<u64> {
    // humantime takes a point without digits after it; the journal does not.
    if at.ends_with(".Z") {
        return None;
    }
    let time = humantime::parse_rfc3339(at).ok()?;
    let dur = time.duration_since(std::time::UNIX_EPOCH).ok()?;
    let secs = if dur.subsec_nanos() > 0 {
        dur.as_secs().checked_add(1)?
    } else {
        dur.as_secs()
    };
    (secs <= LAST_SECOND).then_some(secs)
}

/// The file `path` leads to, links followed, found as `caih` finds it before
/// it locks: two names of one queue must share one lock.
fn resolve(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let mut path = path.to_path_buf();
    // As many links as the kernel follows; a loop fails at open.
    for _ in 0..40 {
        let Ok(target) = std::fs::read_link(&path) else {
            break;
        };
        // An absolute target replaces the whole path.
        path = path.parent().unwrap_or(Path::new("")).join(target);
    }
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return path;
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    match std::fs::canonicalize(dir) {
        Ok(dir) => dir.join(name),
        Err(_) => path,
    }
}

/// The last second that can be written with four digits of year.
const LAST_SECOND: u64 = 253_402_300_799;

/// `secs` since the epoch as `YYYY-MM-DDTHH:MM:SSZ`.
fn utc(secs: u64) -> String {
    let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs);
    humantime::format_rfc3339_seconds(time).to_string()
}

/// The queue in one file.
#[derive(Debug, Clone)]
pub struct Queue {
    path: PathBuf,
}

impl Queue {
    /// The queue at `path`; a missing file is an empty queue.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Every entry as it stands now, in the order they were first queued.
    pub fn entries(&self) -> Result<Vec<Entry>> {
        let _txn = self.lock_shared()?;
        self.entries_unlocked()
    }

    fn entries_unlocked(&self) -> Result<Vec<Entry>> {
        let text = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e).with_context(|| format!("read {}", self.path.display())),
        };
        let mut entries: Vec<Entry> = Vec::new();
        let mut index = std::collections::HashMap::new();
        // A line without its newline was never finished; the next append sets it aside.
        let whole = text.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
        for (n, line) in text[..whole].split(|&b| b == b'\n').enumerate() {
            if line.trim_ascii().is_empty() {
                continue;
            }
            // Skipping a broken line would drop a job, so it stops the command.
            let entry: Entry = serde_json::from_slice(line)
                .with_context(|| format!("{} line {}", self.path.display(), n + 1))?;
            entry
                .validate()
                .with_context(|| format!("{} line {}", self.path.display(), n + 1))?;
            match index.get(&entry.entry_id) {
                Some(&i) => entries[i] = entry,
                None => {
                    index.insert(entry.entry_id.clone(), entries.len());
                    entries.push(entry);
                }
            }
        }
        Ok(entries)
    }

    /// Queue a new waiting entry. Refuses a used id, and a job that has an entry
    /// waiting or claimed: a claimed one waits again by [`Queue::release`].
    pub fn enqueue(&self, entry: &Entry) -> Result<()> {
        self.enqueue_with(|| Ok(entry.clone())).map(|_| ())
    }

    /// Build and queue a new waiting entry under the queue's lock, so checks
    /// against external state (such as a job journal) stay ordered with
    /// [`Queue::end_waits`].
    pub fn enqueue_with(&self, build: impl FnOnce() -> Result<Entry>) -> Result<Entry> {
        let _txn = self.lock()?;
        let entry = build()?;
        if entry.state != State::Waiting {
            bail!("a new entry is waiting");
        }
        for other in self.entries_unlocked()? {
            if other.entry_id == entry.entry_id {
                bail!("entry {} already exists", entry.entry_id);
            }
            if other.job_id == entry.job_id
                && matches!(other.state, State::Waiting | State::Dispatched)
            {
                bail!("job {} already has entry {}", entry.job_id, other.entry_id);
            }
        }
        self.append(&entry)?;
        Ok(entry)
    }

    /// The entry a claim at `now` would take: the highest escalation level, then
    /// the highest priority, then the longest queued.
    pub fn peek(&self, now: u64) -> Result<Option<Entry>> {
        self.peek_at(|| now)
    }

    /// Like [`Queue::peek`], reading the clock after acquiring the shared lock.
    pub fn peek_at(&self, now: impl FnOnce() -> u64) -> Result<Option<Entry>> {
        let _txn = self.lock_shared()?;
        self.peek_unlocked(now())
    }

    fn peek_unlocked(&self, now: u64) -> Result<Option<Entry>> {
        let mut due: Vec<Entry> = self.entries_unlocked()?;
        due.retain(|e| e.is_due(now));
        // Stable: entries of one second stay in the order they were queued.
        due.sort_by_key(|e| {
            (
                std::cmp::Reverse(e.escalation_level),
                std::cmp::Reverse(e.priority),
                e.enqueued_at,
            )
        });
        Ok(due.into_iter().next())
    }

    /// Take the next due entry: it becomes `dispatched`. `None` when none is due.
    pub fn claim(&self, now: u64) -> Result<Option<Entry>> {
        self.claim_at(|| now)
    }

    /// Like [`Queue::claim`], reading the clock after acquiring the queue lock.
    pub fn claim_at(&self, now: impl FnOnce() -> u64) -> Result<Option<Entry>> {
        let _txn = self.lock()?;
        let now = now();
        let Some(mut entry) = self.peek_unlocked(now)? else {
            return Ok(None);
        };
        entry.state = State::Dispatched;
        entry.updated_at = now;
        self.append(&entry)?;
        Ok(Some(entry))
    }

    /// Give a claimed entry back. `RetryEscalate` raises its level.
    pub fn release(
        &self,
        entry_id: &str,
        reason: Option<Reason>,
        wakeup_at: Option<String>,
        now: u64,
    ) -> Result<Entry> {
        self.release_at(entry_id, reason, wakeup_at, || now)
    }

    /// Like [`Queue::release`], reading the clock after acquiring the queue lock.
    pub fn release_at(
        &self,
        entry_id: &str,
        reason: Option<Reason>,
        wakeup_at: Option<String>,
        now: impl FnOnce() -> u64,
    ) -> Result<Entry> {
        self.change_at(entry_id, now, |e| {
            if e.state != State::Dispatched {
                bail!("entry {} is not claimed", e.entry_id);
            }
            if reason == Some(Reason::RetryEscalate) {
                e.escalation_level = e.escalation_level.saturating_add(1);
            }
            e.state = State::Waiting;
            e.reason = reason.unwrap_or(e.reason);
            e.earliest_wakeup_at = wakeup_at;
            Ok(())
        })
    }

    /// Give an entry up, waiting or claimed.
    pub fn cancel(&self, entry_id: &str, now: u64) -> Result<Entry> {
        self.cancel_at(entry_id, || now)
    }

    /// Like [`Queue::cancel`], reading the clock after acquiring the queue lock.
    pub fn cancel_at(&self, entry_id: &str, now: impl FnOnce() -> u64) -> Result<Entry> {
        self.change_at(entry_id, now, |e| {
            if !matches!(e.state, State::Waiting | State::Dispatched) {
                bail!("entry {} has already ended", e.entry_id);
            }
            e.state = State::Cancelled;
            Ok(())
        })
    }

    /// Apply what `caim` now decides for a waiting entry's order, so that a
    /// reset or a free lane wakes it. `None` when the decision changes nothing
    /// (no offer is eligible: the entry stays as it is, for its caller to judge).
    pub fn reconcile(
        &self,
        entry_id: &str,
        decision: &Decision,
        now: u64,
    ) -> Result<Option<Entry>> {
        self.reconcile_at(entry_id, decision, || now)
    }

    /// Like [`Queue::reconcile`], reading the clock after acquiring the queue lock.
    pub fn reconcile_at(
        &self,
        entry_id: &str,
        decision: &Decision,
        now: impl FnOnce() -> u64,
    ) -> Result<Option<Entry>> {
        let _txn = self.lock()?;
        let now = now();
        if now > LAST_SECOND {
            bail!("{now} is no time");
        }
        let mut entry = self
            .entries_unlocked()?
            .into_iter()
            .find(|e| e.entry_id == entry_id)
            .with_context(|| format!("unknown entry {entry_id}"))?;
        if entry.state != State::Waiting {
            bail!("entry {} does not wait", entry.entry_id);
        }
        let (reason, wakeup_at) = match decision {
            Decision::Take { .. } | Decision::Upgrade { .. } => (None, Some(utc(now))),
            Decision::Wait {
                earliest_reset_at: Some(at),
                ..
            } => {
                let at = epoch(at).with_context(|| format!("unreadable reset time {at:?}"))?;
                (Some(Reason::CapacityWait), Some(utc(at)))
            }
            Decision::Wait {
                earliest_reset_at: None,
                ..
            } => (Some(Reason::LanesBusy), None),
            Decision::NoEligible { .. } => return Ok(None),
        };
        entry.reason = reason.unwrap_or(entry.reason);
        entry.earliest_wakeup_at = wakeup_at;
        entry.updated_at = now;
        self.append(&entry)?;
        Ok(Some(entry))
    }

    /// End the waits whose job is over: `cancelled` with a cancelled job,
    /// `expired` with any other ended one. Returns what changed.
    pub fn end_waits(&self, jobs: &[caij::Job], now: u64) -> Result<Vec<Entry>> {
        let _txn = self.lock()?;
        self.end_waits_locked(jobs, now)
    }

    /// Load jobs and end the waits whose job is over under the queue's lock,
    /// so job checks stay ordered with [`Queue::enqueue_with`].
    pub fn end_waits_with(
        &self,
        load: impl FnOnce() -> Result<(Vec<caij::Job>, u64)>,
    ) -> Result<Vec<Entry>> {
        let _txn = self.lock()?;
        let (jobs, now) = load()?;
        self.end_waits_locked(&jobs, now)
    }

    fn end_waits_locked(&self, jobs: &[caij::Job], now: u64) -> Result<Vec<Entry>> {
        let mut ended = Vec::new();
        for mut entry in self.entries_unlocked()? {
            let job = jobs.iter().find(|j| j.job_id == entry.job_id);
            let Some(job) = job.filter(|j| entry.state == State::Waiting && j.state.is_terminal())
            else {
                continue;
            };
            entry.state = if job.state == caij::JobState::Cancelled {
                State::Cancelled
            } else {
                State::Expired
            };
            entry.updated_at = now;
            self.append(&entry)?;
            ended.push(entry);
        }
        Ok(ended)
    }

    /// Change one entry under the queue's lock and append the result.
    fn change_at(
        &self,
        entry_id: &str,
        now: impl FnOnce() -> u64,
        change: impl FnOnce(&mut Entry) -> Result<()>,
    ) -> Result<Entry> {
        let _txn = self.lock()?;
        let mut entry = self
            .entries_unlocked()?
            .into_iter()
            .find(|e| e.entry_id == entry_id)
            .with_context(|| format!("unknown entry {entry_id}"))?;
        change(&mut entry)?;
        entry.updated_at = now();
        self.append(&entry)?;
        Ok(entry)
    }

    fn append(&self, entry: &Entry) -> Result<()> {
        entry.validate()?;
        caih::append_record(&self.path, &serde_json::to_string(entry)?)
    }

    fn txn_path(&self) -> PathBuf {
        let mut path = resolve(&self.path).into_os_string();
        path.push(".txn");
        PathBuf::from(path)
    }

    /// Hold off writers until the returned file is dropped. When neither the
    /// queue nor its lock file exists yet, there is nothing to serialize.
    fn lock_shared(&self) -> Result<Option<File>> {
        let path = self.txn_path();
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if !self.path.exists() {
                    return Ok(None);
                }
                match OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .open(&path)
                {
                    Ok(file) => file,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::PermissionDenied
                                | std::io::ErrorKind::ReadOnlyFilesystem
                        ) =>
                    {
                        return Ok(None);
                    }
                    Err(e) => return Err(e).with_context(|| format!("open {}", path.display())),
                }
            }
            Err(e) => return Err(e).with_context(|| format!("open {}", path.display())),
        };
        file.lock_shared()
            .with_context(|| format!("lock {}", path.display()))?;
        Ok(Some(file))
    }

    /// Hold off other changes until the returned file is dropped.
    fn lock(&self) -> Result<File> {
        let path = self.txn_path();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        file.lock()
            .with_context(|| format!("lock {}", path.display()))?;
        Ok(file)
    }
}
