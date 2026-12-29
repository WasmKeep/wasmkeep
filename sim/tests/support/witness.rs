//! Crashable disk for the inert witness machine, shared by unit tests and
//! madsim. File sync and directory sync are independent persistence barriers.
use crate::witness::{Append, Disk, Error, Position, StoreId};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub const ID: StoreId = StoreId([1; 16]);
pub const OTHER_ID: StoreId = StoreId([2; 16]);
pub const ACTOR: &str = "tenant/app/counter/a";

#[derive(Debug, Default)]
pub struct Image {
    pub durable: BTreeMap<String, Vec<u8>>,
    staged: BTreeMap<String, Option<Vec<u8>>>,
    synced: BTreeMap<String, bool>,
    pub events: Vec<String>,
    /// Fail exactly this numbered mutation/barrier, before or after applying.
    pub fail_at: Option<usize>,
    pub fail_after: bool,
    calls: usize,
    /// How many more files the disk takes; `None`: any.
    pub free: Option<usize>,
    /// Whether [`KEPT`] files' room is kept for landings and seals.
    pub kept: bool,
}
/// The room that a disk with an end keeps for landings and seals, in files.
pub const KEPT: usize = 3;
#[derive(Debug, Clone, Default)]
pub struct MemoryDisk(pub Arc<Mutex<Image>>);
impl MemoryDisk {
    pub fn crash(&self) {
        let mut d = self.0.lock().unwrap();
        d.staged.clear();
        d.synced.clear();
        d.fail_at = None;
        d.calls = 0;
    }
    pub fn fail(&self, call: usize, after: bool) {
        let mut d = self.0.lock().unwrap();
        d.calls = 0;
        d.fail_at = Some(call);
        d.fail_after = after;
    }
    fn action(&self, name: String, f: impl FnOnce(&mut Image)) -> Result<(), Error> {
        let mut d = self.0.lock().unwrap();
        d.calls += 1;
        let fail = d.fail_at == Some(d.calls);
        d.events.push(name);
        if fail && !d.fail_after {
            return Err(Error::Disk("injected".into()));
        }
        f(&mut d);
        if fail {
            Err(Error::Disk("injected".into()))
        } else {
            Ok(())
        }
    }
}
impl Disk for MemoryDisk {
    fn files(&mut self) -> Result<BTreeMap<String, Vec<u8>>, Error> {
        Ok(self.0.lock().unwrap().durable.clone())
    }
    fn stage(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        if let Some(free) = &mut self.0.lock().unwrap().free {
            *free = free
                .checked_sub(1)
                .ok_or_else(|| Error::Disk("no space left".into()))?;
        }
        self.action(format!("write {key}"), |d| {
            d.staged.insert(key.into(), Some(bytes.to_vec()));
            d.synced.insert(key.into(), false);
        })
    }
    fn sync_file(&mut self, key: &str) -> Result<(), Error> {
        self.action(format!("file {key}"), |d| {
            d.synced.insert(key.into(), true);
        })
    }
    fn sync_directory(&mut self) -> Result<(), Error> {
        self.action("directory".into(), |d| {
            for (key, bytes) in std::mem::take(&mut d.staged) {
                match bytes {
                    Some(bytes) if d.synced.remove(&key) == Some(true) => {
                        d.durable.insert(key, bytes);
                    }
                    None => {
                        d.durable.remove(&key);
                    }
                    _ => {}
                }
            }
        })
    }
    fn remove(&mut self, key: &str) -> Result<(), Error> {
        self.action(format!("remove {key}"), |d| {
            d.staged.insert(key.into(), None);
            d.free = d.free.map(|free| free + 1);
        })
    }
    fn stage_kept(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        {
            let mut d = self.0.lock().unwrap();
            if d.free == Some(0) && std::mem::take(&mut d.kept) {
                d.free = Some(KEPT);
                d.events.push("give back".into());
            }
        }
        self.stage(key, bytes)
    }
    fn keeps_room(&mut self) -> bool {
        let mut d = self.0.lock().unwrap();
        match d.free {
            Some(free) if !d.kept && free > 2 * KEPT => {
                d.free = Some(free - KEPT);
                d.kept = true;
            }
            _ => {}
        }
        d.free.is_none() || d.kept
    }
}
pub fn position(txid: u64) -> Position {
    Position {
        generation: u64::from(txid != 0),
        txid,
    }
}
pub fn append(txid: u64) -> Append {
    Append {
        actor: ACTOR.into(),
        generation: 1,
        segment: position(txid),
        parent: position(txid - 1),
        bytes: txid.to_be_bytes().to_vec(),
    }
}
