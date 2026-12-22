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
    job.cancel(2).expect("cancel");
    caij::append(&jobs, &job).expect("append");
    assert_eq!(take("q-3", "job-1").status.code(), Some(1), "ended job");
}
