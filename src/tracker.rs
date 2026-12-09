use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

/// A partition of a source: a Kafka topic-partition, or one input file.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartKey {
    pub topic: Arc<str>,
    pub partition: i32,
}

impl std::fmt::Display for PartKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}[{}]", self.topic, self.partition)
    }
}

#[derive(Default)]
struct Part {
    /// Offsets handed to the pipeline and not yet part of a committed prefix; `true` once done.
    pending: BTreeMap<i64, bool>,
    /// Next offset to read after a restart, i.e. what gets committed.
    next: Option<i64>,
    dirty: bool,
}

/// Tracks in-flight positions so only fully delivered prefixes get committed.
///
/// Offsets are registered in read order and may complete in any order. The commit point is the
/// end of the longest completed prefix of registered offsets, so gaps in Kafka offsets
/// (compaction, transaction markers) need no special case.
#[derive(Default)]
pub struct Tracker {
    parts: Mutex<HashMap<PartKey, Part>>,
}

impl Tracker {
    pub fn register(&self, key: &PartKey, offset: i64) {
        let mut parts = self.parts.lock().unwrap();
        parts.entry(key.clone()).or_default().pending.insert(offset, false);
    }

    pub fn ack(&self, key: &PartKey, offset: i64) {
        let mut parts = self.parts.lock().unwrap();
        // A revoked partition drops its state; a late ack for it is ignored.
        let Some(part) = parts.get_mut(key) else { return };
        if let Some(done) = part.pending.get_mut(&offset) {
            *done = true;
        }
        while let Some(entry) = part.pending.first_entry() {
            if !*entry.get() {
                break;
            }
            let (off, _) = entry.remove_entry();
            part.next = Some(off + 1);
            part.dirty = true;
        }
    }

    /// Commit points that moved since the last call.
    pub fn take_commits(&self) -> Vec<(PartKey, i64)> {
        let mut parts = self.parts.lock().unwrap();
        let mut out = Vec::new();
        for (k, p) in parts.iter_mut() {
            if p.dirty {
                p.dirty = false;
                out.push((k.clone(), p.next.unwrap()));
            }
        }
        out.sort();
        out
    }

    /// Current commit points for these partitions, then forgets them.
    pub fn revoke(&self, keys: &[PartKey]) -> Vec<(PartKey, i64)> {
        let mut parts = self.parts.lock().unwrap();
        keys.iter()
            .filter_map(|k| parts.remove(k).and_then(|p| p.next.map(|n| (k.clone(), n))))
            .collect()
    }

    pub fn in_flight(&self) -> usize {
        self.parts.lock().unwrap().values().map(|p| p.pending.len()).sum()
    }
}
