use serde_json::{Value, json};

use crate::{cli::bauplan, lines};

#[test]
fn ambiguous_column_name() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "-f",
            "tests/fixtures/queries/ambiguous_column_name.sql",
        ])
        .assert()
        .code(1);
}

#[test]
fn expected_zero_results() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "SELECT trip_time, trip_miles FROM taxi_fhvhv WHERE pickup_datetime >= '2046-01-01T00:00:00-05:00'",
        ])
        .assert()
        .success();
}

#[test]
fn nested_queries() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "-f",
            "tests/fixtures/queries/nested_queries_check.sql",
        ])
        .assert()
        .success();
}

#[test]
fn order_by() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "SELECT PULocationID AS id_1, PULocationID, trip_miles AS miles_1 FROM taxi_fhvhv WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00' AND pickup_datetime < '2023-01-02T00:00:00-05:00' ORDER BY 1 LIMIT 5",
        ])
        .assert()
        .success()
        .stdout(lines(&[
            "COLUMN        TYPE     NULLABLE",
            "id_1          Int64    true",
            "PULocationID  Int64    true",
            "miles_1       Float64  true",
        ]));
}

#[test]
fn reshaped_scan() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "SELECT PULocationID AS id_1, PULocationID, trip_miles AS miles_1 FROM taxi_fhvhv WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00' AND pickup_datetime < '2023-01-02T00:00:00-05:00' LIMIT 5",
        ])
        .assert()
        .success()
        .stdout(lines(&[
            "COLUMN        TYPE     NULLABLE",
            "id_1          Int64    true",
            "PULocationID  Int64    true",
            "miles_1       Float64  true",
        ]));
}

#[test]
fn subquery_optimized_scan() {
    bauplan()
        .args([
            "query",
            "--no-cache",
            "WITH a AS (SELECT PULocationID AS id_1, trip_miles, pickup_datetime FROM taxi_fhvhv WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00' AND pickup_datetime < '2023-01-02T00:00:00-05:00') SELECT MAX(id_1) AS max_id_1, 'ciao' AS ciao_1 FROM a",
        ])
        .assert()
        .success()
        .stdout(lines(&[
            "COLUMN    TYPE   NULLABLE",
            "max_id_1  Int64  true",
            "ciao_1    Utf8   false",
            "",
            "max_id_1  ciao_1",
            "265       ciao",
        ]));
}

#[test]
fn with_results_json_output() {
    let output = bauplan()
        .args([
            "-O",
            "json",
            "query",
            "--no-cache",
            "SELECT 1 AS id, CAST(NULL AS BIGINT) AS age",
        ])
        .assert()
        .success();

    let query: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert!(query["job_id"].is_string());
    assert!(query["base_commit"]["commit_hash"].is_string());
    assert_eq!(
        query["schema"]["fields"],
        json!([
            {"name": "id", "type": "int64", "nullable": false},
            {"name": "age", "type": "int64", "nullable": true}
        ])
    );
    assert_eq!(query["results"], json!([{"id": 1, "age": null}]));
}

#[test]
fn run_twice() {
    bauplan()
        .args([
            "query",
            "SELECT PULocationID, COUNT(*) FROM taxi_fhvhv WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00' AND pickup_datetime < '2023-01-02T00:00:00-05:00' GROUP BY 1 ORDER BY PULocationID",
        ])
        .assert()
        .success()
        .stdout(lines(&[
            "3             973",
            "4             1314",
            "5             132",
            "6             207"
        ]));

    bauplan()
        .args([
            "query",
            "SELECT PULocationID, COUNT(*) FROM taxi_fhvhv WHERE pickup_datetime >= '2023-01-01T00:00:00-05:00' AND pickup_datetime < '2023-01-02T00:00:00-05:00' GROUP BY 1 ORDER BY PULocationID",
        ])
        .assert()
        .success()
        .stdout(lines(&[
            "3             973",
            "4             1314",
            "5             132",
            "6             207"
        ]));
}
