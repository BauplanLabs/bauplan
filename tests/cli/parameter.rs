use crate::bauplan;

#[test]
fn list_parameters_json() {
    let output = bauplan()
        .args([
            "parameter",
            "ls",
            "-O",
            "json",
            "-p",
            "tests/fixtures/parameters",
        ])
        .assert()
        .success();
    let parameters: serde_json::Value =
        serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(parameters["location_id"]["default"], 138);
    assert_eq!(parameters["golden_ratio"]["default"], 1.666);
    assert_eq!(parameters["use_random_forest"]["default"], true);
    assert_eq!(
        parameters["start_datetime"]["default"],
        "2023-01-01T00:00:00+00:00"
    );
}
