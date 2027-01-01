//! What `map repair` notes in the bucket: that a run is at it, so that no second one
//! begins beside it, and which maps the command holds, so that it lifts no hold that
//! somebody else set.
//!
//! ```text
//! control/map-repair/<tenant>/<app>
//! ```
use std::collections::BTreeMap;

use anyhow::Context as _;
use serde_json::{Value, json};
use wasmkeep_cluster::lease::{Bucket as _, BucketError, Version};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::StateRoot;

/// The deploy by which the command held a map. With it, a hold that somebody set later on the
/// same map is another one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SetBy {
    /// The version's id.
    pub(super) version: String,
    /// Its sequence.
    pub(super) seq: u64,
}

/// The maps that the command holds, `CLASS/MAP`.
pub(super) type Held = BTreeMap<String, SetBy>;

/// What it says.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Said {
    /// The run that is at it: `None` once it has ended.
    run: Option<String>,
    /// Who started it, on which machine, and when.
    by: String,
    maps: Held,
}
impl Said {
    fn encode(&self) -> Vec<u8> {
        let set_by: BTreeMap<_, _> = self
            .maps
            .iter()
            .map(|(map, by)| (map, json!({ "version": by.version, "seq": by.seq })))
            .collect();
        // `maps` is what an older `wasmkeep` reads, and would lift without a look at who set
        // the hold since: for it there is none.
        json!({ "run": self.run, "by": self.by, "maps": [], "set_by": set_by })
            .to_string()
            .into_bytes()
    }
    /// A map without its deploy is of an older `wasmkeep`, which did not note it.
    /// Nothing tells whose hold that is now, so it is nobody's.
    fn decode(body: &[u8]) -> Option<Self> {
        let v: Value = serde_json::from_slice(body).ok()?;
        let text = |v: &Value| v.as_str().map(str::to_owned);
        Some(Self {
            run: match &v["run"] {
                Value::Null => None,
                run => Some(text(run)?),
            },
            by: text(&v["by"])?,
            maps: match &v["set_by"] {
                Value::Null => Held::new(),
                set_by => set_by
                    .as_object()?
                    .iter()
                    .map(|(map, by)| {
                        let (version, seq) = (text(&by["version"])?, by["seq"].as_u64()?);
                        Some((map.clone(), SetBy { version, seq }))
                    })
                    .collect::<Option<_>>()?,
            },
        })
    }
}

/// This run's note. Every write of it is on the one before: if another run took it over,
/// the next one fails, and this run stops.
pub(super) struct Note<'a> {
    keys: &'a ObjectStoreBucket,
    key: String,
    /// This run, also once `said` no longer names it.
    own: String,
    said: Said,
    version: Version,
    /// The run that this one took over.
    pub(super) before: Option<String>,
}

impl<'a> Note<'a> {
    /// Begins the run: refused while another one is at it, unless that is taken over.
    pub(super) async fn begin(
        keys: &'a ObjectStoreBucket,
        root: &StateRoot,
        run: &str,
        by: String,
        take_over: bool,
    ) -> anyhow::Result<Self> {
        let key = format!("control/map-repair/{}/{}", root.tenant(), root.app());
        let found = keys
            .get(&key)
            .await
            .context("reading the note of map repair")?;
        let mut said = Said::default();
        if let Some((body, _)) = &found {
            said = Said::decode(body).with_context(|| {
                format!(
                    "{key} in the bucket is not a note that this version reads. Nothing was changed"
                )
            })?;
            anyhow::ensure!(
                said.run.is_none() || take_over,
                "another `map repair` of this app has not ended: started by {}. If it still \
                 runs, let it. If it was killed: run this again with --take-over. Nothing was \
                 changed",
                said.by
            );
        }
        let before = said.run.replace(run.to_owned());
        said.by = by;
        let body = said.encode();
        let written = match &found {
            None => keys.create(&key, body).await,
            Some((_, version)) => keys.replace(&key, body, version).await,
        };
        let version = written.map_err(|e| match e {
            BucketError::Conflict => {
                anyhow::anyhow!("another `map repair` began at this moment. Nothing was changed")
            }
            e => anyhow::anyhow!("writing the note of map repair: {e}. Nothing was changed"),
        })?;
        Ok(Self {
            keys,
            key,
            own: run.to_owned(),
            said,
            version,
            before,
        })
    }

    /// The maps that the command holds, by this run or by one before.
    pub(super) fn maps(&self) -> &Held {
        &self.said.maps
    }

    /// Notes other maps: once they are held, and before they are lifted. So a run that is
    /// killed in between leaves a hold that nobody claims, and the next one does not lift
    /// it: never one that somebody else set.
    pub(super) async fn set(&mut self, maps: Held) -> anyhow::Result<()> {
        self.said.maps = maps;
        self.write().await
    }

    /// Whether this run still has it: asked before what cannot be done twice at once.
    pub(super) async fn still_mine(&mut self) -> anyhow::Result<()> {
        self.write().await
    }

    /// A write of this run that was cut off (Ctrl-C) or whose answer was lost may have
    /// landed all the same: the note is then this run's still, under a version that it does
    /// not know. That one is read and written on.
    async fn write(&mut self) -> anyhow::Result<()> {
        let body = self.said.encode();
        for _ in 0..3 {
            let written = self.keys.replace(&self.key, body.clone(), &self.version);
            match written.await {
                Ok(version) => {
                    self.version = version;
                    return Ok(());
                }
                Err(BucketError::Conflict) => {}
                Err(e) => anyhow::bail!("writing the note of map repair: {e}: this run stops"),
            }
            let found = self.keys.get(&self.key).await;
            let found = found.context("reading the note of map repair: this run stops")?;
            let Some((there, version)) = found else { break };
            let mine = Said::decode(&there)
                .is_some_and(|said| said.run.as_deref() == Some(self.own.as_str()));
            if !mine && there[..] != body[..] {
                break;
            }
            self.version = version;
        }
        anyhow::bail!("another `map repair` has taken this one over: this run stops")
    }

    /// Release by conditional write alone. Even an empty note may belong
    /// to the next run by the time an unconditional delete arrives.
    pub(super) async fn end(mut self) -> anyhow::Result<()> {
        self.said.run = None;
        self.said.by.clear();
        self.write().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;
    use wasmkeep_cluster::control::Keys as _;

    fn users() -> Held {
        let by = SetBy {
            version: "v2".into(),
            seq: 2,
        };
        BTreeMap::from([("kv/users".to_owned(), by)])
    }

    /// Of an older `wasmkeep`, which wrote no deploy: a hold on its maps may be anybody's.
    #[test]
    fn a_map_without_its_deploy_is_not_the_commands() {
        let said = Said {
            maps: users(),
            ..Said::default()
        };
        let mut body: Value = serde_json::from_slice(&said.encode()).unwrap();
        assert_eq!(body["maps"], json!([]), "an older one would lift these");
        assert_eq!(Said::decode(body.to_string().as_bytes()), Some(said));
        body.as_object_mut().unwrap().remove("set_by");
        body["maps"] = json!(["kv/users"]);
        let older = Said::decode(body.to_string().as_bytes());
        assert_eq!(older, Some(Said::default()));
    }

    /// Ctrl-C in the middle of a write: it landed, and the run never saw the answer. The
    /// run still ends itself, so that the next one starts without `--take-over`.
    #[tokio::test]
    async fn a_write_that_was_cut_off_does_not_keep_the_run_open() {
        let keys = ObjectStoreBucket::new(Arc::new(InMemory::new()), "p/");
        let root = StateRoot::new("p", "t", "a");
        for held in [users(), Held::new()] {
            let mut one = Note::begin(&keys, &root, "1", "me".into(), false)
                .await
                .unwrap();
            let before = one.version.clone();
            one.set(held.clone()).await.unwrap();
            one.version = before;
            one.end().await.unwrap();
            let mut two = Note::begin(&keys, &root, "2", "me".into(), false)
                .await
                .unwrap();
            assert_eq!(two.maps(), &held);
            two.set(Held::new()).await.unwrap();
            two.end().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_release_is_the_next_runs_starting_version() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};

        // Only DELETE waits. Poll the first run through its conditional
        // release, let the next acquire and record a hold, then finish it.
        let store = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_delete_per_call: std::time::Duration::from_secs(1),
                ..Default::default()
            },
        );
        let keys = ObjectStoreBucket::new(Arc::new(store), "p/");
        let root = StateRoot::new("p", "t", "a");
        let begin = async |run: &str| {
            Note::begin(&keys, &root, run, run.into(), false)
                .await
                .unwrap()
        };
        let first = begin("1").await;
        let mut ending = std::pin::pin!(first.end());
        let released = futures_util::poll!(&mut ending);
        let mut second = begin("2").await;
        let held = users();
        second.set(held.clone()).await.unwrap();
        match released {
            std::task::Poll::Ready(result) => result.unwrap(),
            std::task::Poll::Pending => ending.await.unwrap(),
        }
        second.still_mine().await.unwrap();
        second.end().await.unwrap();
        assert_eq!(begin("3").await.maps(), &held);
    }

    #[tokio::test]
    async fn one_run_at_a_time_and_the_maps_stay_noted() {
        let keys = ObjectStoreBucket::new(Arc::new(InMemory::new()), "p/");
        let root = StateRoot::new("p", "t", "a");
        let begin = async |run: &str, take_over: bool| {
            Note::begin(&keys, &root, run, format!("by {run}"), take_over).await
        };
        let users = users();
        let mut one = begin("1", false).await.unwrap();
        assert!(one.maps().is_empty());
        one.set(users.clone()).await.unwrap();
        let refused = begin("2", false).await.err().unwrap().to_string();
        assert!(
            refused.contains("by 1") && refused.contains("--take-over"),
            "{refused}"
        );
        // Killed. What it held is still known.
        let mut two = begin("2", true).await.unwrap();
        assert_eq!(two.maps(), &users);
        // It was not, and finds out before it does anything.
        assert!(one.still_mine().await.is_err() && one.set(users.clone()).await.is_err());
        assert!(one.end().await.is_err());
        two.still_mine().await.unwrap();
        // Ended with a map held: no one has to take it over, and the map is noted.
        two.end().await.unwrap();
        let mut three = begin("3", false).await.unwrap();
        assert_eq!(three.maps(), &users);
        three.set(Held::new()).await.unwrap();
        three.end().await.unwrap();
        let key = "control/map-repair/t/a";
        let keys_left = keys.list_keys("control/").await.unwrap();
        assert_eq!(
            keys_left
                .iter()
                .map(|(k, _)| k.as_str())
                .collect::<Vec<_>>(),
            [key]
        );
        let (body, _) = keys.get(key).await.unwrap().unwrap();
        assert_eq!(Said::decode(&body), Some(Said::default()));
        begin("4", false).await.unwrap();
    }
}
