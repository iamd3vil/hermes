use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

#[derive(Debug)]
pub struct OffsetStore {
    path: PathBuf,
    state: Mutex<StoreState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct OffsetFile {
    #[serde(default)]
    mappings: BTreeMap<String, BTreeMap<i32, i64>>,
}

#[derive(Debug, Clone, Default)]
struct StoreState {
    mappings: BTreeMap<String, BTreeMap<i32, i64>>,
    dirty: bool,
    version: u64,
}

impl OffsetStore {
    pub async fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!("failed to create offset directory {}", parent.display())
            })?;
        }

        let state = match tokio::fs::read_to_string(&path).await {
            Ok(contents) => serde_json::from_str::<OffsetFile>(&contents)
                .with_context(|| format!("failed to parse offset file {}", path.display()))?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => OffsetFile::default(),
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to read offset file {}", path.display()));
            }
        };

        Ok(Self {
            path,
            state: Mutex::new(StoreState {
                mappings: state.mappings,
                dirty: false,
                version: 0,
            }),
        })
    }

    pub async fn get(&self, mapping_id: &str, partition: i32) -> Option<i64> {
        let state = self.state.lock().await;
        state
            .mappings
            .get(mapping_id)
            .and_then(|partitions| partitions.get(&partition))
            .copied()
    }

    pub async fn set(&self, mapping_id: &str, partition: i32, next_offset: i64) {
        let mut state = self.state.lock().await;
        let offset_changed = match state.mappings.get_mut(mapping_id) {
            Some(partitions) => partitions.insert(partition, next_offset) != Some(next_offset),
            None => {
                let mut partitions = BTreeMap::new();
                partitions.insert(partition, next_offset);
                state.mappings.insert(mapping_id.to_owned(), partitions);
                true
            }
        };

        if offset_changed {
            mark_dirty(&mut state);
        }
    }

    /// Persists the current in-memory offsets to disk and returns exactly
    /// what was written, so callers can update gauges from the durable
    /// snapshot rather than a fresh post-flush read (which would race with
    /// concurrent writers and overstate persisted progress). Returns `None`
    /// when nothing was dirty and no I/O was performed.
    pub async fn flush(&self) -> Result<Option<Vec<(String, i32, i64)>>> {
        let (snapshot, snapshot_version) = {
            let state = self.state.lock().await;
            if !state.dirty {
                return Ok(None);
            }

            (
                OffsetFile {
                    mappings: state.mappings.clone(),
                },
                state.version,
            )
        };

        let serialized =
            serde_json::to_vec_pretty(&snapshot).context("failed to serialize offsets")?;

        let temp_path = self.temp_path();
        tokio::fs::write(&temp_path, &serialized)
            .await
            .with_context(|| format!("failed to write offset temp file {}", temp_path.display()))?;
        tokio::fs::rename(&temp_path, &self.path)
            .await
            .with_context(|| {
                format!(
                    "failed to replace offset file {} with {}",
                    self.path.display(),
                    temp_path.display()
                )
            })?;

        {
            let mut state = self.state.lock().await;
            if state.version == snapshot_version {
                state.dirty = false;
            }
        }

        // Flatten the just-persisted snapshot. This is what is durably on
        // disk; any writes that landed after the clone above belong to a
        // later version and will be exported by the next flush.
        let persisted = snapshot
            .mappings
            .into_iter()
            .flat_map(|(mapping_id, partitions)| {
                partitions
                    .into_iter()
                    .map(move |(partition, offset)| (mapping_id.clone(), partition, offset))
            })
            .collect();

        Ok(Some(persisted))
    }

    fn temp_path(&self) -> PathBuf {
        let mut temp = self.path.clone();
        let extension = match self.path.extension().and_then(|value| value.to_str()) {
            Some(existing) => format!("{existing}.tmp"),
            None => "tmp".to_string(),
        };
        temp.set_extension(extension);
        temp
    }
}

fn mark_dirty(state: &mut StoreState) {
    state.dirty = true;
    state.version = state.version.wrapping_add(1);
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::OffsetStore;

    #[tokio::test]
    async fn flush_persists_offsets_and_load_round_trips() {
        let path = unique_test_file("offset-roundtrip");
        let parent = path.parent().unwrap().to_path_buf();

        let store = OffsetStore::load(&path).await.unwrap();
        store.set("orders", 0, 11).await;
        store.set("orders", 1, 19).await;
        store.flush().await.unwrap();

        let contents = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(contents.contains("\"orders\""));
        assert!(contents.contains("\"0\": 11"));
        assert!(contents.contains("\"1\": 19"));

        let reloaded = OffsetStore::load(&path).await.unwrap();
        assert_eq!(reloaded.get("orders", 0).await, Some(11));
        assert_eq!(reloaded.get("orders", 1).await, Some(19));
        assert_eq!(reloaded.get("orders", 2).await, None);

        let _ = std::fs::remove_dir_all(parent);
    }

    #[tokio::test]
    async fn flush_without_changes_is_a_no_op() {
        let path = unique_test_file("offset-noop");
        let parent = path.parent().unwrap().to_path_buf();

        let store = OffsetStore::load(&path).await.unwrap();
        store.flush().await.unwrap();

        assert!(!path.exists());

        let _ = std::fs::remove_dir_all(parent);
    }

    #[test]
    fn temp_path_appends_tmp_suffix() {
        let store = OffsetStore {
            path: PathBuf::from("state/offsets.json"),
            state: Default::default(),
        };

        assert_eq!(store.temp_path(), PathBuf::from("state/offsets.json.tmp"));
    }

    fn unique_test_file(prefix: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir()
            .join(format!("hermes-{prefix}-{}-{unique}", std::process::id()))
            .join("offsets.json")
    }
}
