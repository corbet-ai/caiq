//! The command, run.

use std::path::Path;
use std::process::{Command, Output};

fn caiq(queue: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_caiq"))
        .arg("--queue")
        .arg(queue)
        .args(args)
        .output()
        .expect("caiq runs")
}

fn json(out: &Output) -> serde_json::Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("JSON")
}

const NEW: &[&str] = &[
    "enqueue",
    "--id",
    "q-1",
    "--job-id",
    "job-1",
    "--kind",
    "act",
    "--zone",
    "public",
    "--type",
    "this-tier-wait",
    "--json",
];

#[test]
fn enqueue_list_claim_release_cancel() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let new = json(&caiq(&q, NEW));
    assert_eq!(
        (&new["order_id"], &new["reason"]),
        (&"job-1".into(), &"capacity_wait".into())
    );
    assert_eq!(json(&caiq(&q, &["list", "--json"]))[0]["state"], "waiting");
    let now = "1800000000";
    assert_eq!(
        json(&caiq(&q, &["peek", "--now", now, "--json"]))["state"],
        "waiting"
    );
    assert_eq!(
        json(&caiq(&q, &["claim", "--now", now, "--json"]))["state"],
        "dispatched"
    );
    let empty = caiq(&q, &["claim", "--now", now, "--json"]);
    assert_eq!(empty.status.code(), Some(1));
    assert!(empty.stdout.is_empty());
    let back = json(&caiq(
        &q,
        &[
            "release",
            "--id",
            "q-1",
            "--reason",
            "retry_escalate",
            "--json",
        ],
    ));
    assert_eq!(back["escalation_level"], 1);
    assert_eq!(
        json(&caiq(&q, &["cancel", "--id", "q-1", "--json"]))["state"],
        "cancelled"
    );
    assert_eq!(
        json(&caiq(&q, &["list", "--state", "waiting", "--json"])),
        serde_json::json!([])
    );
    assert_eq!(caiq(&q, &["enqueue", "--id", "q-2"]).status.code(), Some(2));
    assert_eq!(caiq(&q, &["cancel", "--id", "no"]).status.code(), Some(1));
}

#[test]
fn a_job_in_the_journal_gives_the_fields_and_an_ended_one_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let jobs = dir.path().join("jobs.jsonl");
    let mut job =
        caij::Job::new("job-1", "act", "fast", "private", "", "now-any-tier", 1).expect("job");
    caij::submit_guarded(&jobs, &job).expect("submit");
    let jobs_arg = jobs.to_str().expect("path");
    let take = |id: &str, job: &str| {
        caiq(
            &q,
            &[
                "enqueue", "--id", id, "--job-id", job, "--jobs", jobs_arg, "--json",
            ],
        )
    };
    let entry = json(&take("q-1", "job-1"));
    assert_eq!(
        (&entry["zone"], &entry["tier"], &entry["order_type"]),
        (&"private".into(), &"fast".into(), &"now-any-tier".into())
    );
    assert!(entry.get("price_limit").is_none());
    assert_eq!(take("q-2", "job-2").status.code(), Some(1), "unknown job");
    // The job's zone is only made stricter, and a word that is no zone is refused.
    for (job, zone) in [("job-3", "private"), ("job-4", "secret")] {
        let new = caij::Job::new(job, "act", "", zone, "", "now-any-tier", 1).expect("job");
        caij::submit_guarded(&jobs, &new).expect("submit");
    }
    let zoned = |id: &str, job: &str, zone: &str| {
        caiq(
            &q,
            &[
                "enqueue", "--id", id, "--job-id", job, "--jobs", jobs_arg, "--zone", zone,
            ],
        )
    };
    assert_eq!(zoned("z-1", "job-3", "public").status.code(), Some(1));
    assert_eq!(take("z-2", "job-4").status.code(), Some(1));
    assert_eq!(zoned("z-3", "job-4", "public").status.code(), Some(1));
    assert!(zoned("z-4", "job-3", "private").status.success());
    let stricter = caij::Job::new("job-5", "act", "", "private", "", "now-any-tier", 1);
    caij::submit_guarded(&jobs, &stricter.expect("job")).expect("submit");
    assert!(zoned("z-5", "job-5", "confidential").status.success());
    job.cancel(2).expect("cancel");
    caij::append(&jobs, &job).expect("append");
    assert_eq!(take("q-3", "job-1").status.code(), Some(1), "ended job");
}

#[test]
fn a_match_plan_wakes_a_lane_wait_or_sets_its_reset() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let plan = dir.path().join("plan.json");
    let mut busy = NEW.to_vec();
    busy.extend(["--reason", "lanes_busy"]);
    json(&caiq(&q, &busy));
    let claim = |now: &str| caiq(&q, &["claim", "--now", now, "--json"]);
    assert_eq!(claim("1800000000").status.code(), Some(1), "asleep");

    let apply = |decision: serde_json::Value| {
        std::fs::write(&plan, serde_json::json!({"decision": decision}).to_string())
            .expect("write");
        let path = plan.to_str().expect("path");
        json(&caiq(
            &q,
            &[
                "reconcile",
                "--id",
                "q-1",
                "--plan",
                path,
                "--now",
                "1800000000",
                "--json",
            ],
        ))
    };
    let wait = |reset: Option<&str>| serde_json::json!({"action": "wait", "tier": "fast", "earliest_reset_at": reset, "reason": "r"});
    assert_eq!(
        apply(serde_json::json!({"action": "no_eligible", "reason": "r"})),
        serde_json::json!([])
    );
    let reset = apply(wait(Some("2027-01-15T08:00:10Z")));
    assert_eq!(
        (&reset[0]["reason"], &reset[0]["earliest_wakeup_at"]),
        (&"capacity_wait".into(), &"2027-01-15T08:00:10Z".into())
    );
    assert_eq!(apply(wait(None))[0]["reason"], "lanes_busy");
    assert_eq!(claim("1900000000").status.code(), Some(1), "asleep again");
    let free = apply(serde_json::json!(
        {"action": "take", "tier": "fast", "account": "a", "model": "m", "pool": null}
    ));
    assert_eq!(free[0]["earliest_wakeup_at"], "2027-01-15T08:00:00Z");
    assert_eq!(json(&claim("1800000000"))["entry_id"], "q-1");
    assert_eq!(caiq(&q, &["reconcile"]).status.code(), Some(2));
}

#[test]
fn the_wait_of_an_ended_job_ends() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let jobs = dir.path().join("jobs.jsonl");
    let jobs_arg = jobs.to_str().expect("path");
    json(&caiq(&q, NEW));
    let reconcile = || caiq(&q, &["reconcile", "--jobs", jobs_arg, "--json"]);
    assert_eq!(reconcile().status.code(), Some(1), "no journal there");
    let mut job = caij::Job::new("job-1", "act", "", "public", "", "", 1).expect("job");
    caij::submit_guarded(&jobs, &job).expect("submit");
    assert_eq!(json(&reconcile()), serde_json::json!([]));
    job.land(2).expect("land");
    caij::append(&jobs, &job).expect("append");
    assert_eq!(json(&reconcile())[0]["state"], "expired");
    assert_eq!(json(&reconcile()), serde_json::json!([]));
}

#[test]
fn a_zone_nobody_names_is_the_strictest() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let jobs = dir.path().join("jobs.jsonl");
    let job = caij::Job::new("job-1", "act", "", "", "", "now-any-tier", 1).expect("job");
    caij::submit_guarded(&jobs, &job).expect("submit");
    let from_job = json(&caiq(
        &q,
        &[
            "enqueue",
            "--id",
            "a",
            "--job-id",
            "job-1",
            "--jobs",
            jobs.to_str().expect("path"),
            "--json",
        ],
    ));
    assert_eq!(from_job["zone"], "confidential");
    let by_hand = json(&caiq(
        &q,
        &[
            "enqueue",
            "--id",
            "b",
            "--job-id",
            "job-2",
            "--kind",
            "act",
            "--type",
            "this-tier-wait",
            "--json",
        ],
    ));
    assert_eq!(by_hand["zone"], "confidential");
}

#[test]
fn enqueue_and_reconcile_read_jobs_inside_the_queue_lock() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let txn = dir.path().join("q.jsonl.txn");
    let jobs = dir.path().join("jobs.jsonl");
    let jobs_arg = jobs.to_str().expect("path");

    let open_lock = || {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&txn)
            .expect("open txn");
        file.lock().expect("lock txn");
        file
    };

    // Part 1: enqueue --jobs must read jobs.jsonl only after acquiring q.jsonl.txn.
    let job1 = caij::Job::new("job-1", "act", "", "public", "", "now-any-tier", 1).expect("job");
    caij::submit_guarded(&jobs, &job1).expect("submit job-1");
    let lock = open_lock();
    let child = Command::new(env!("CARGO_BIN_EXE_caiq"))
        .arg("--queue")
        .arg(&q)
        .args([
            "enqueue", "--id", "q-1", "--job-id", "job-1", "--jobs", jobs_arg,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn enqueue");
    std::thread::sleep(std::time::Duration::from_millis(150));
    caij::transition_guarded(&jobs, "job-1", |j| j.cancel(2)).expect("cancel job-1");
    drop(lock);
    let out = child.wait_with_output().expect("wait enqueue");
    assert!(
        !out.status.success(),
        "enqueue succeeded for a cancelled job: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let entries = caiq::Queue::new(&q).entries().expect("entries");
    assert!(
        !entries
            .iter()
            .any(|e| e.entry_id == "q-1" && e.state == caiq::State::Waiting),
        "q-1 should not be waiting after job-1 was cancelled"
    );

    // Part 2: reconcile --jobs must read jobs.jsonl only after acquiring q.jsonl.txn.
    let job2 = caij::Job::new("job-2", "act", "", "public", "", "now-any-tier", 1).expect("job");
    caij::submit_guarded(&jobs, &job2).expect("submit job-2");
    json(&caiq(
        &q,
        &[
            "enqueue", "--id", "q-2", "--job-id", "job-2", "--jobs", jobs_arg, "--json",
        ],
    ));
    let lock = open_lock();
    let child = Command::new(env!("CARGO_BIN_EXE_caiq"))
        .arg("--queue")
        .arg(&q)
        .args(["reconcile", "--jobs", jobs_arg, "--json"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn reconcile");
    std::thread::sleep(std::time::Duration::from_millis(150));
    caij::transition_guarded(&jobs, "job-2", |j| j.cancel(2)).expect("cancel job-2");
    drop(lock);
    let out = child.wait_with_output().expect("wait reconcile");
    let changed = json(&out);
    let arr = changed.as_array().expect("array");
    assert!(
        arr.iter()
            .any(|e| e["entry_id"] == "q-2" && e["state"] == "cancelled"),
        "expected q-2 to be cancelled, got {changed}"
    );
}

#[test]
fn empty_tier_or_price_limit_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let jobs = dir.path().join("jobs.jsonl");
    let job =
        caij::Job::new("job-1", "act", "free", "public", "free", "now-any-tier", 1).expect("job");
    caij::submit_guarded(&jobs, &job).expect("submit");
    let jobs_arg = jobs.to_str().expect("path");

    let run = |extra: &[&str]| {
        let mut args = vec![
            "enqueue", "--id", "q-1", "--job-id", "job-1", "--jobs", jobs_arg,
        ];
        args.extend_from_slice(extra);
        caiq(&q, &args)
    };
    assert_eq!(
        run(&["--price-limit", "", "--tier", ""]).status.code(),
        Some(1)
    );
    assert_eq!(run(&["--price-limit", ""]).status.code(), Some(1));
    assert_eq!(run(&["--tier", ""]).status.code(), Some(1));
    assert!(caiq::Queue::new(&q).entries().expect("entries").is_empty());
}

#[test]
fn claim_samples_wall_clock_after_acquiring_lock() {
    let dir = tempfile::tempdir().expect("temp dir");
    let q = dir.path().join("q.jsonl");
    let txn = dir.path().join("q.jsonl.txn");

    let start = caij::now_secs();
    let mut t0 = start;
    for _ in 0..60 {
        let now = caij::now_secs();
        if now > start {
            t0 = now;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let wakeup = humantime::format_rfc3339_seconds(
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(t0 + 1),
    )
    .to_string();
    let t0_str = t0.to_string();
    json(&caiq(
        &q,
        &[
            "enqueue",
            "--id",
            "q-1",
            "--job-id",
            "job-1",
            "--kind",
            "act",
            "--zone",
            "public",
            "--type",
            "this-tier-wait",
            "--wakeup-at",
            &wakeup,
            "--now",
            &t0_str,
            "--json",
        ],
    ));

    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&txn)
        .expect("open txn");
    lock.lock().expect("lock txn");

    let child = Command::new(env!("CARGO_BIN_EXE_caiq"))
        .arg("--queue")
        .arg(&q)
        .args(["claim", "--json"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn claim");

    for _ in 0..150 {
        if caij::now_secs() > t0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let before_release = caij::now_secs();
    drop(lock);

    let out = child.wait_with_output().expect("wait claim");
    let claimed = json(&out);
    assert_eq!(claimed["entry_id"], "q-1");
    let updated_at = claimed["updated_at"].as_u64().expect("updated_at");
    assert!(
        updated_at >= before_release,
        "updated_at {updated_at} predates lock release {before_release}"
    );
}
