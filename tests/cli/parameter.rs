use crate::bauplan;
use predicates::str::contains;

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

#[test]
fn reject_non_finite_defaults() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("bauplan_project.yml");
    let project = "project:\n  id: 641d33d8-a6c2-4525-90d5-d54e7f27c36f\n";
    std::fs::write(&path, project)?;

    for value in ["NaN", "inf", "1e309"] {
        bauplan()
            .current_dir(dir.path())
            .args(["parameter", "set", "x", value, "--type", "float"])
            .args(["-O", "json"])
            .assert()
            .failure()
            .stdout("")
            .stderr(contains("non-finite value for parameter \"x\""));
    }
    assert_eq!(std::fs::read_to_string(&path)?, project);

    std::fs::write(
        &path,
        format!("{project}parameters:\n  x: {{type: float, default: .inf}}\n"),
    )?;
    bauplan()
        .current_dir(dir.path())
        .args(["parameter", "ls", "-O", "json"])
        .assert()
        .failure()
        .stdout("")
        .stderr(contains("non-finite value for parameter \"x\""));
    Ok(())
}
