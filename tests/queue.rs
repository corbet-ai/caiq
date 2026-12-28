//! The journal and the order in which waits are claimed.

use std::sync::Arc;

use caiq::{Entry, OrderType, Queue, Reason, State, Zone};

const NOW: u64 = 1_800_000_000;

fn entry(id: &str) -> Entry {
    Entry {
        entry_id: id.to_owned(),
        job_id: format!("job-{id}"),
        order_id: format!("o-{id}"),
        kind: "act".to_owned(),
        tier: None,
        zone: Zone::Public,
        price_limit: None,
        order_type: OrderType::ThisTierWait,
        priority: 0,
        escalation_level: 0,
        state: State::Waiting,
        reason: Reason::CapacityWait,
        earliest_wakeup_at: None,
        enqueued_at: NOW,
        updated_at: NOW,
    }
}

fn queue() -> (tempfile::TempDir, Queue) {
    let dir = tempfile::tempdir().expect("temp dir");
    let queue = Queue::new(dir.path().join("state/queue.jsonl"));
    (dir, queue)
}

fn claimed(queue: &Queue, now: u64) -> Option<String> {
    queue.claim(now).expect("claim").map(|e| e.entry_id)
}

#[test]
fn escalation_then_priority_then_age_decide_who_goes_first() {
    let (_dir, queue) = queue();
    let mut urgent = entry("urgent");
    urgent.priority = 10;
    let mut escalated = entry("escalated");
    escalated.escalation_level = 1;
    let mut older = entry("older");
    older.enqueued_at = NOW - 5;
    for e in [entry("first"), older, urgent, escalated] {
        queue.enqueue(&e).expect("enqueue");
    }
    for expected in ["escalated", "urgent", "older", "first"] {
        assert_eq!(claimed(&queue, NOW).as_deref(), Some(expected));
    }
    assert_eq!(claimed(&queue, NOW), None);
}

#[test]
fn an_entry_waits_until_its_time_and_a_lane_wait_until_it_is_woken() {
    let (_dir, queue) = queue();
    let mut later = entry("later");
    later.earliest_wakeup_at = Some("2027-01-15T08:00:10Z".to_owned());
    let mut busy = entry("busy");
    busy.reason = Reason::LanesBusy;
    queue.enqueue(&later).expect("enqueue");
    queue.enqueue(&busy).expect("enqueue");
    assert_eq!(claimed(&queue, NOW + 9), None);
    assert_eq!(claimed(&queue, NOW + 10).as_deref(), Some("later"));
    assert_eq!(claimed(&queue, NOW + 1_000_000), None);
}

#[test]
fn a_release_brings_a_claim_back_and_a_failure_raises_it() {
    let (_dir, queue) = queue();
    queue.enqueue(&entry("a")).expect("enqueue");
    assert!(queue.release("a", None, None, NOW).is_err(), "not claimed");
    claimed(&queue, NOW).expect("claimed");
    let back = queue
        .release("a", Some(Reason::RetryEscalate), None, NOW + 1)
        .expect("release");
    assert_eq!((back.state, back.escalation_level), (State::Waiting, 1));
    assert_eq!(claimed(&queue, NOW + 1).as_deref(), Some("a"));
    queue.cancel("a", NOW + 2).expect("cancel");
    assert!(queue.cancel("a", NOW + 3).is_err());
    assert!(queue.release("a", None, None, NOW + 3).is_err());
}

#[test]
fn what_would_double_a_job_or_break_the_file_is_refused() {
    let (dir, queue) = queue();
    queue.enqueue(&entry("a")).expect("enqueue");
    let mut same_id = entry("a");
    same_id.job_id = "job-other".to_owned();
    let err = queue.enqueue(&same_id).unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
    let mut same_job = entry("b");
    same_job.job_id = "job-a".to_owned();
    assert!(queue.enqueue(&same_job).is_err(), "job already waits");
    let mut bad = entry("c");
    bad.earliest_wakeup_at = Some("tomorrow".to_owned());
    assert!(queue.enqueue(&bad).is_err());
    bad = entry("c d");
    assert!(queue.enqueue(&bad).is_err());

    let path = dir.path().join("state/queue.jsonl");
    let good = std::fs::read(&path).expect("read");
    // A writer that died half way: the line is ignored, then set aside.
    std::fs::write(&path, [good.as_slice(), b"{\"entry_id\":"].concat()).expect("write");
    assert_eq!(queue.entries().expect("entries").len(), 1);
    queue
        .enqueue(&entry("e"))
        .expect("enqueue after a torn line");
    assert_eq!(queue.entries().expect("entries").len(), 2);
    queue.cancel("a", NOW).expect("cancel");
    let err = queue.enqueue(&entry("a")).unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
    // A whole line that is no entry stops the command instead of dropping a job.
    std::fs::write(&path, [good.as_slice(), b"{}\n"].concat()).expect("write");
    assert!(queue.entries().is_err());
}

#[test]
fn concurrent_claims_never_share_an_entry() {
    let (_dir, queue) = queue();
    let queue = Arc::new(queue);
    let writers: Vec<_> = (0..8)
        .map(|n| {
            let queue = Arc::clone(&queue);
            std::thread::spawn(move || queue.enqueue(&entry(&format!("e{n}"))).expect("enqueue"))
        })
        .collect();
    writers.into_iter().for_each(|t| t.join().expect("join"));
    let claimers: Vec<_> = (0..12)
        .map(|_| {
            let queue = Arc::clone(&queue);
            std::thread::spawn(move || claimed(&queue, NOW))
        })
        .collect();
    let mut taken: Vec<String> = claimers
        .into_iter()
        .filter_map(|t| t.join().expect("join"))
        .collect();
    assert_eq!(taken.len(), 8);
    taken.sort();
    taken.dedup();
    assert_eq!(taken.len(), 8);
}

#[test]
fn a_claimed_job_is_not_queued_twice() {
    let (_dir, queue) = queue();
    queue.enqueue(&entry("a")).expect("enqueue");
    claimed(&queue, NOW).expect("claimed");
    let mut again = entry("b");
    again.job_id = "job-a".to_owned();
    assert!(queue.enqueue(&again).is_err());
    queue.cancel("a", NOW).expect("cancel");
    queue
        .enqueue(&again)
        .expect("enqueue after the first ended");
}

#[test]
fn a_queue_reached_by_a_link_shares_its_lock() {
    let dir = tempfile::tempdir().expect("temp dir");
    let link = dir.path().join("link.jsonl");
    std::os::unix::fs::symlink("real.jsonl", &link).expect("symlink");
    // Before the file exists and after.
    for id in ["a", "b"] {
        Queue::new(&link).enqueue(&entry(id)).expect("enqueue");
        assert!(dir.path().join("real.jsonl.txn").exists());
        assert!(!dir.path().join("link.jsonl.txn").exists());
    }
}

#[test]
fn a_time_outside_the_journals_form_is_refused() {
    assert_eq!(caiq::epoch("2027-01-15T08:00:10.Z"), None);
    assert!(caiq::epoch("2027-01-15T08:00:10.5Z").is_some());
    let (_dir, queue) = queue();
    queue.enqueue(&entry("a")).expect("enqueue");
    let take = caiq::Decision::NoEligible {
        reason: "r".to_owned(),
    };
    assert!(queue.reconcile("a", &take, u64::MAX).is_err());
}

#[test]
fn invalid_fields_in_the_journal_stop_reads() {
    let base = entry("a");
    let cases = [
        ("trailing dot wakeup", {
            let mut v = serde_json::to_value(&base).expect("json");
            v["earliest_wakeup_at"] = "2027-01-15T08:00:10.Z".into();
            v
        }),
        ("unparseable wakeup", {
            let mut v = serde_json::to_value(&base).expect("json");
            v["earliest_wakeup_at"] = "tomorrow".into();
            v
        }),
        ("empty entry_id", {
            let mut v = serde_json::to_value(&base).expect("json");
            v["entry_id"] = "".into();
            v
        }),
        ("uppercase kind", {
            let mut v = serde_json::to_value(&base).expect("json");
            v["kind"] = "ACT".into();
            v
        }),
    ];
    for (name, bad) in cases {
        let (dir, queue) = queue();
        let path = dir.path().join("state/queue.jsonl");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, format!("{bad}\n")).expect("write");
        assert!(queue.entries().is_err(), "{name}: entries should fail");
        assert!(queue.peek(NOW).is_err(), "{name}: peek should fail");
        assert!(queue.claim(NOW).is_err(), "{name}: claim should fail");
    }
}

#[test]
fn reconcile_no_eligible_still_checks_entry_state_and_journal() {
    let no_eligible = caiq::Decision::NoEligible {
        reason: "r".to_owned(),
    };
    let (dir, q) = queue();
    let missing = q
        .reconcile("missing", &no_eligible, NOW)
        .expect_err("missing entry");
    assert!(missing.to_string().contains("unknown entry"), "{missing}");

    q.enqueue(&entry("a")).expect("enqueue");
    claimed(&q, NOW).expect("claim");
    let dispatched = q
        .reconcile("a", &no_eligible, NOW)
        .expect_err("dispatched entry");
    assert!(
        dispatched.to_string().contains("does not wait"),
        "{dispatched}"
    );

    q.cancel("a", NOW).expect("cancel");
    let cancelled = q
        .reconcile("a", &no_eligible, NOW)
        .expect_err("cancelled entry");
    assert!(
        cancelled.to_string().contains("does not wait"),
        "{cancelled}"
    );

    let path = dir.path().join("state/queue.jsonl");
    let mut text = std::fs::read_to_string(&path).expect("read");
    text.push_str("{}\n");
    std::fs::write(&path, text).expect("write corrupt line");
    assert!(q.reconcile("a", &no_eligible, NOW).is_err());

    let (dir2, q2) = queue();
    q2.enqueue(&entry("w")).expect("enqueue");
    let path2 = dir2.path().join("state/queue.jsonl");
    let lines_before = std::fs::read_to_string(&path2)
        .expect("read")
        .lines()
        .count();
    assert_eq!(q2.reconcile("w", &no_eligible, NOW).expect("ok"), None);
    let lines_after = std::fs::read_to_string(&path2)
        .expect("read")
        .lines()
        .count();
    assert_eq!(lines_after, lines_before);
}

#[test]
fn entries_and_peek_wait_for_the_transaction_lock() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let (dir, q) = queue();
    q.enqueue(&entry("a")).expect("enqueue");
    let txn = dir.path().join("state/queue.jsonl.txn");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&txn)
        .expect("open txn");
    lock.lock().expect("lock txn");

    let released = Arc::new(AtomicBool::new(false));
    let q_entries = q.clone();
    let r_entries = Arc::clone(&released);
    let t_entries = std::thread::spawn(move || {
        let _ = q_entries.entries().expect("entries");
        r_entries.load(Ordering::Acquire)
    });
    let q_peek = q.clone();
    let r_peek = Arc::clone(&released);
    let t_peek = std::thread::spawn(move || {
        let _ = q_peek.peek(NOW).expect("peek");
        r_peek.load(Ordering::Acquire)
    });

    std::thread::sleep(std::time::Duration::from_millis(100));
    released.store(true, Ordering::Release);
    drop(lock);

    assert!(
        t_entries.join().expect("join entries"),
        "entries returned while .txn was held exclusively"
    );
    assert!(
        t_peek.join().expect("join peek"),
        "peek returned while .txn was held exclusively"
    );

    // Reading a missing queue returns empty without creating a .txn file.
    let (empty_dir, empty_q) = queue();
    assert!(empty_q.entries().expect("empty entries").is_empty());
    assert_eq!(empty_q.peek(NOW).expect("empty peek"), None);
    assert!(!empty_dir.path().join("state/queue.jsonl.txn").exists());
}

#[test]
fn subsecond_wakeup_and_reset_round_up() {
    assert_eq!(caiq::epoch("2027-01-15T08:00:10.9Z"), Some(NOW + 11));
    assert_eq!(caiq::epoch("2027-01-15T08:00:10.000Z"), Some(NOW + 10));
    assert_eq!(caiq::epoch("9999-12-31T23:59:59.5Z"), None);

    let (_dir, q) = queue();
    let mut later = entry("later");
    later.earliest_wakeup_at = Some("2027-01-15T08:00:10.9Z".to_owned());
    q.enqueue(&later).expect("enqueue");
    assert_eq!(claimed(&q, NOW + 10), None);
    assert_eq!(claimed(&q, NOW + 11).as_deref(), Some("later"));

    q.enqueue(&entry("reset")).expect("enqueue");
    let wait = caiq::Decision::Wait {
        tier: "fast".to_owned(),
        earliest_reset_at: Some("2027-01-15T08:00:10.9Z".to_owned()),
        reason: "r".to_owned(),
    };
    let updated = q
        .reconcile("reset", &wait, NOW)
        .expect("reconcile")
        .expect("some");
    assert_eq!(
        updated.earliest_wakeup_at.as_deref(),
        Some("2027-01-15T08:00:11Z")
    );
}

#[test]
fn tier_and_price_limit_must_be_non_empty_visible_ascii() {
    let (_dir, q) = queue();
    let mut bad = entry("t-empty");
    bad.tier = Some(String::new());
    assert!(q.enqueue(&bad).is_err());

    let mut bad = entry("p-empty");
    bad.price_limit = Some(String::new());
    assert!(q.enqueue(&bad).is_err());

    let mut bad = entry("t-space");
    bad.tier = Some("has space".to_owned());
    assert!(q.enqueue(&bad).is_err());

    let mut bad = entry("p-long");
    bad.price_limit = Some("x".repeat(65));
    assert!(q.enqueue(&bad).is_err());
}
