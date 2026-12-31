use crate::cli::bauplan;
use predicates::str::{contains, starts_with};

#[test]
fn ls() {
    bauplan()
        .args(["-O", "json", "job", "ls", "--limit", "1"])
        .assert()
        .success()
        .stdout(starts_with("{\"items\":"));
}

#[test]
fn ls_rejects_zero_limit() {
    bauplan()
        .args(["job", "ls", "--limit", "0"])
        .assert()
        .failure()
        .stderr(contains("--limit"));
}

#[test]
fn get_missing_job() {
    bauplan()
        .args(["job", "get", "00000000-0000-0000-0000-000000000000"])
        .assert()
        .failure()
        .stderr(contains("Job not found."));
}
