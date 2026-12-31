use crate::{bauplan, test_branch};
use bauplan_api::job::{JobStatus, JobWithTasks};
use predicates::str::contains;

#[test]
fn dry_run() {
    bauplan()
        .args([
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/simple_taxi_dag",
        ])
        .assert()
        .success()
        .stderr(contains("[stdout] num_rows= "));
}

#[test]
fn run_json_output() {
    let output = bauplan()
        .args([
            "-O",
            "json",
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/simple_taxi_dag",
        ])
        .assert()
        .success();
    let job: JobWithTasks = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(job.job.status, JobStatus::Completed);
    output.stderr(predicates::str::is_empty());
}

#[test]
fn expectations_returns_int() {
    bauplan()
        .args([
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/expectation_returns_int",
        ])
        .assert()
        .code(1)
        .stdout(contains("expectation returned unsupported type: int"));
}

#[test]
fn run_failing_expectation() {
    bauplan()
        .args([
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/failing_expectation",
        ])
        .assert()
        .code(1)
        .stdout(contains("Expectation failed"));
}

#[test]
fn run_assert_in_expectation() {
    bauplan()
        .args([
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/assert_in_expectation",
        ])
        .assert()
        .code(1)
        .stderr(contains("assert False"));
}

#[test]
fn skip_failing_expectation() {
    bauplan()
        .args([
            "run",
            "--ref",
            "main",
            "--dry-run",
            "--no-cache",
            "--skip-expectations",
            "-p",
            "tests/fixtures/failing_expectation",
        ])
        .assert()
        .success();
}

#[test]
fn materialize_partitioned_by_year() {
    let branch = test_branch("e2e_test_for_materialization");

    bauplan()
        .args([
            "run",
            "--ref",
            &branch.name,
            "--no-cache",
            "-p",
            "tests/fixtures/materialize_partitioned_by_year",
        ])
        .assert()
        .success();
}

#[test]
fn multiparent() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/multiparent",
        ])
        .assert()
        .success()
        .stderr(contains("val_0,val_1,val_0,val_1,val_0,val_1"));
}

// TODO: add this back once we have explicit fixtures. For now this depends
// on the environment being set up correctly, but we want people to be able to
// run tests themselves.
// #[test]
// fn no_write_access() {
//     // Supposed to fail, because it's supposed to be run as a non-admin user.
//     bauplan()
//         .args(["run", "--ref", "main", "-p", "tests/fixtures/prophet"])
//         .assert()
//         .code(1)
//         .stderr(contains("you don't have write access to"));
// }

// Disabled - this depends on careful timing to make sure a node fails during a
// model write, and producing that timing is easier in unit tests.
// See: service-runner-poc-go/service/bauplan_runner_poc/test/integration/physical_plan/physical_plan_test.go

// use crate::cli::bauplan;
// use predicates::prelude::*;
//
// const BRANCH_NAME: &str = "e2e_cli_parallelized";
//
// #[test]
// fn run() {
//     let _ = bauplan().args(["branch", "delete", BRANCH_NAME]).ok();
//
//     bauplan()
//         .args(["branch", "create", BRANCH_NAME])
//         .assert()
//         .success();
//
//     bauplan()
//         .args([
//             "run",
//             "--no-cache",
//             "--branch", BRANCH_NAME,
//             "--param", "child_1_should_fail=false",
//             "--param", "child_2_should_fail=false",
//             "--param", "child_3_should_fail=false",
//             "--param", "grand_child_1_should_fail=true",
//             "--param", "child_1_should_sleep=false",
//             "--param", "child_2_should_sleep=false",
//             "--param", "child_3_should_sleep=false",
//             "--param", "grand_child_1_should_sleep=false",
//             "-p", "tests/fixtures/parallel_models",
//         ])
//         .assert()
//         .code(1)
//         .stdout(contains("timed").not())
//         .stdout(contains("Task failed"))
//         .stdout(contains("s3write parallel_child_1"));
// }

#[test]
fn parameters_project() {
    bauplan()
        .args([
            "run",
            "--no-cache",
            "--dry-run",
            "-p",
            "tests/fixtures/parameters",
            "--param",
            "location_id=123",
            "--param",
            "golden_ratio=4.2",
            "--param",
            "use_random_forest=false",
            "--param",
            "start_datetime=2023-01-01T00:00:00+00:00",
            "--param",
            "end_datetime=2023-01-02T00:00:00+00:00",
        ])
        .assert()
        .success()
        .stderr(contains("golden_ratio=4.2"))
        .stderr(contains("use_random_forest=False"))
        .stderr(contains("start_datetime=2023-01-01T00:00:00+00:00"))
        .stderr(contains("end_datetime=2023-01-02T00:00:00+00:00"))
        .stderr(contains("yayparams.num_rows=629154"))
        .stderr(contains("yayparams.num_columns=3"));
}

#[test]
fn parameters_project_default_values() {
    bauplan()
        .args([
            "run",
            "--no-cache",
            "--dry-run",
            "-p",
            "tests/fixtures/parameters",
        ])
        .assert()
        .success()
        .stderr(contains("golden_ratio=1.666"))
        .stderr(contains("use_random_forest=True"))
        .stderr(contains("start_datetime=2023-01-01T00:00:00+00:00"))
        .stderr(contains("end_datetime=2023-01-03T00:00:00+00:00"))
        .stderr(contains("yayparams.num_rows=1037238"))
        .stderr(contains("yayparams.num_columns=3"));
}

#[test]
fn parquet_field_ids() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/parquet_field_ids",
        ])
        .assert()
        .success();
}

#[test]
fn prophet_with_materialization() {
    let branch = test_branch("prophet_with_materialization");

    bauplan()
        .args([
            "run",
            "--ref",
            &branch.name,
            "--no-cache",
            "-p",
            "tests/fixtures/prophet",
        ])
        .assert()
        .success()
        .stderr(contains("ciao gianx"));
}

#[test]
fn prophet() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/prophet",
        ])
        .assert()
        .success()
        .stderr(contains("ciao gianx"));
}

#[test]
fn python_3_12() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/python_3_12",
        ])
        .assert()
        .success()
        .stderr(contains("Running on python 3.12."));
}

#[test]
fn python_3_13() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/python_3_13",
        ])
        .assert()
        .success()
        .stderr(contains("Running on python 3.13."));
}

#[test]
fn sdk_expectations_project() {
    bauplan()
        .args([
            "run",
            "--dry-run",
            "--no-cache",
            "-p",
            "tests/fixtures/python_3_12",
        ])
        .assert()
        .success()
        .stderr(contains("Running on python 3.12."));
}
