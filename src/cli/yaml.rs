use std::{io, path::Path};

use anyhow::bail;
use nondestructive::yaml;

/// Edit a YAML file and write it back in block style.
pub(crate) fn edit(
    path: &Path,
    f: impl FnOnce(&mut yaml::Document) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut doc = match std::fs::read_to_string(path) {
        Ok(content) => yaml::from_slice(&content)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => yaml::Document::new(),
        Err(e) => return Err(e.into()),
    };

    f(&mut doc)?;

    let mut res = doc.pretty(&yaml::Format::new()).to_string();
    if !res.ends_with('\n') {
        res.push('\n');
    }

    if let Some(parent) = path.parent()
        && !parent.exists()
    {
        std::fs::create_dir_all(parent)?;
    }

    std::fs::write(path, res)?;
    Ok(())
}

/// Navigate into a nested YAML mapping by key path, creating any missing
/// intermediate mappings along the way. Returns a `MappingMut` pointing at
/// the innermost mapping.
///
/// `path` must be non-empty. For example, `&["parameters", "location_id"]`
/// returns a `MappingMut` for the `location_id` entry.
pub(crate) fn mapping_at_path<'a>(
    doc: &'a mut yaml::Document,
    path: &[&str],
) -> anyhow::Result<yaml::MappingMut<'a>> {
    assert!(!path.is_empty());

    let mut current = match doc.as_ref().as_any() {
        yaml::Any::Null | yaml::Any::Mapping(_) => doc.as_mut().make_mapping(),
        _ => bail!("invalid file: not a dictionary"),
    };

    for &key in path {
        // We treat empty sections like `parameters:` as missing because
        // YAML parses them as null instead of an empty mapping.
        if current.as_ref().get(key).is_none_or(|v| v.is_null()) {
            let _ = current.insert(key, yaml::Separator::Auto).make_mapping();
        }

        let Some(next) = current.get_into_mut(key).and_then(|v| v.into_mapping_mut()) else {
            bail!("key {key:?} exists, but is not a dictionary");
        };

        current = next
    }

    Ok(current)
}

pub(crate) fn upsert_str(m: &mut yaml::MappingMut<'_>, key: &str, value: &str) {
    if let Some(mut v) = m.get_mut(key) {
        v.set_string(value);
    } else {
        m.insert_string(key, value);
    }
}

pub(crate) fn upsert_bool(m: &mut yaml::MappingMut<'_>, key: &str, value: bool) {
    if let Some(mut v) = m.get_mut(key) {
        v.set_bool(value);
    } else {
        m.insert_bool(key, value);
    }
}

pub(crate) fn upsert_i64(m: &mut yaml::MappingMut<'_>, key: &str, value: i64) {
    if let Some(mut v) = m.get_mut(key) {
        v.set_i64(value);
    } else {
        m.insert_i64(key, value);
    }
}

pub(crate) fn upsert_f64(m: &mut yaml::MappingMut<'_>, key: &str, value: f64) {
    if let Some(mut v) = m.get_mut(key) {
        v.set_f64(value);
    } else {
        m.insert_f64(key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping_at_path_start_empty() -> anyhow::Result<()> {
        let mut doc = yaml::from_slice("null")?;
        let mut m = mapping_at_path(&mut doc, &["a", "b", "c"])?;
        m.insert_string("key", "value");

        let output = doc.to_string();
        let parsed: serde_yaml::Value = serde_yaml::from_str(&output)?;
        assert_eq!(parsed["a"]["b"]["c"]["key"].as_str(), Some("value"));

        Ok(())
    }

    #[test]
    fn mapping_at_path_create() -> anyhow::Result<()> {
        let mut doc = yaml::from_slice("root: 1\na:\n")?;
        let mut m = mapping_at_path(&mut doc, &["a", "b", "c"])?;
        m.insert_string("key", "value");

        let output = doc.to_string();
        let parsed: serde_yaml::Value = serde_yaml::from_str(&output)?;
        assert_eq!(parsed["a"]["b"]["c"]["key"].as_str(), Some("value"));
        assert_eq!(parsed["root"].as_i64(), Some(1));

        Ok(())
    }

    #[test]
    fn mapping_at_path_existing() -> anyhow::Result<()> {
        let input = "\
top:
  nested:
    existing: 42
";
        let mut doc = yaml::from_slice(input)?;
        let mut m = mapping_at_path(&mut doc, &["top", "nested"])?;
        m.insert_string("added", "hello");

        let output = doc.to_string();
        assert!(output.contains("existing: 42"));
        assert!(output.contains("added: hello"));

        Ok(())
    }
}
