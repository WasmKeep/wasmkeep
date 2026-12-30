//! Whether the ownership record says which history is an actor's, in this app and now
//! ([ADR 0068], section 6): the one gate, asked by each hold before it restores.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use wasmkeep_cluster::app_format::floor::Minor;

use super::Cluster;
use super::identity::FloorRead;

/// How long an answer is used, an "open" for one heartbeat horizon at most.
const TTL: Duration = Duration::from_secs(10);

/// An acquisition asks again once less than this part of that is left: its restore would
/// find the answer too old.
const LAST_PART: u32 = 5;

/// What the gate was last read as.
#[derive(Debug, Default)]
pub(super) struct HistoryGate {
    /// The last answer, and when it was asked for.
    read: Option<(tokio::time::Instant, bool)>,
    /// The last read that got none: when it ended, and why.
    failed: Option<(tokio::time::Instant, String)>,
}

impl HistoryGate {
    /// The last answer, if it is used without another read. `spare`: and still will be when
    /// a restore asks that begins now.
    fn fresh(&self, horizon: Duration, spare: bool) -> Option<(tokio::time::Instant, bool)> {
        self.read.filter(|(at, open)| {
            let whole = if *open { TTL.min(horizon) } else { TTL };
            let used = at.elapsed();
            used < whole && (!spare || whole - used >= whole / LAST_PART)
        })
    }

    /// The answer once a read was tried. The one before stays while there is no newer, but
    /// an "open" only for `horizon`, in which a node counts as live after its last
    /// heartbeat: past it, one that this node never saw may be up and not go by the record.
    /// And a "shut" only if it was asked for `after` that, if a time is given.
    fn answer(
        &self,
        horizon: Duration,
        after: Option<tokio::time::Instant>,
    ) -> Result<bool, String> {
        let why = |failed: &Option<(_, String)>| match failed {
            Some((_, why)) => why.clone(),
            None => "no answer".into(),
        };
        match self.read {
            Some((at, true)) if at.elapsed() > horizon => Err(why(&self.failed)),
            Some((at, false)) if after.is_some_and(|after| at < after) => Err(why(&self.failed)),
            Some((_, open)) => Ok(open),
            None => Err(why(&self.failed)),
        }
    }
}

impl Cluster {
    /// Whether the gate of ADR 0068 is open for this app
    /// ([`wasmkeep_cluster::upgrade::history_by_record`]): its upgrade floor is there, and
    /// every live node of it says the word. Nothing is read by a node of an older version,
    /// or in an app whose records carry no head.
    ///
    /// Read at most every [`TTL`], once for all who ask meanwhile, and by an acquisition
    /// before its restore asks ([`Self::history_gate_ahead`]). While there is no
    /// answer the last one is kept, an "open" for one heartbeat horizon: it goes from shut
    /// to open once, but for a node that passed its checks before the floor was written and
    /// is seen only later. Beside that one, a node that still goes by the record refuses
    /// what it would, or serves the same.
    ///
    /// # Errors
    /// There is no answer now, and none from before that still counts.
    pub(crate) async fn history_by_record(&self) -> Result<bool, String> {
        self.history_gate_asked(false).await
    }

    /// [`Self::history_by_record`], for a hold whose record may have been written with the
    /// gate open: an answer "shut" from before this question says nothing of that record,
    /// and is not used, nor kept while there is no newer.
    ///
    /// # Errors
    /// As there; and if the last answer was "shut" and there is none now.
    pub(crate) async fn history_by_record_now(&self) -> Result<bool, String> {
        self.history_gate_asked(true).await
    }

    async fn history_gate_asked(&self, now: bool) -> Result<bool, String> {
        if !self.may_go_by_record() {
            return Ok(false);
        }
        let horizon = Duration::from_millis(self.heartbeat_horizon_ms);
        let asked = tokio::time::Instant::now();
        let mut gate = self.history_gate.lock().await;
        if let Some((at, open)) = gate.fresh(horizon, false)
            && (open || !now || at >= asked)
        {
            return Ok(open);
        }
        // One that waited for another's read which failed does not send its own: a bucket
        // that answers nothing would keep each for as long as all before it.
        let failed_meanwhile = matches!(&gate.failed, Some((ended, _)) if *ended >= asked);
        if !failed_meanwhile {
            self.renew_history_gate(&mut gate).await;
        }
        gate.answer(horizon, now.then_some(asked))
    }

    /// An acquisition begins, and its restore will ask [`Self::history_by_record`]: read on
    /// a task of its own unless the last answer still does then, so that the hold waits for
    /// no request of it that it could have sent beside its own. Nothing while somebody
    /// reads. A record that may be of an open gate is read after this was asked, so a "shut"
    /// from here is not used for it ([`Self::history_by_record_now`]).
    pub(super) fn history_gate_ahead(self: &Arc<Self>) {
        if !self.may_go_by_record() {
            return;
        }
        let Ok(mut gate) = Arc::clone(&self.history_gate).try_lock_owned() else {
            return;
        };
        let horizon = Duration::from_millis(self.heartbeat_horizon_ms);
        if gate.fresh(horizon, true).is_some() {
            return;
        }
        let cluster = Arc::clone(self);
        let context = crate::traces::current();
        tokio::spawn(crate::traces::scope(context, async move {
            cluster.renew_history_gate(&mut gate).await;
        }));
    }

    /// Whether this version goes by the records, and those of this app carry a head.
    fn may_go_by_record(&self) -> bool {
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        self.own_minor.as_ref().is_ok_and(|this| *this >= release) && self.owners.recorded_head()
    }

    /// The gate was just read as `open`, in an app whose records carry a head (tests).
    #[cfg(test)]
    pub(crate) async fn goes_by_record(&self, open: bool) {
        self.owners.set_recorded_head(true);
        self.history_gate.lock().await.read = Some((tokio::time::Instant::now(), open));
    }

    async fn renew_history_gate(&self, gate: &mut HistoryGate) {
        // Before the first request of the read: what it answers was true no later than this.
        let before = tokio::time::Instant::now();
        match self.read_history_gate().await {
            Ok(open) => {
                gate.read = Some((before, open));
                gate.failed = None;
            }
            Err(why) => gate.failed = Some((tokio::time::Instant::now(), why)),
        }
    }

    /// The app's upgrade floor was just read as `floor`.
    pub(super) fn note_floor(&self, floor: Option<Minor>) {
        let opens = wasmkeep_cluster::upgrade::history_by_record(Ok(floor), []).is_ok();
        self.floor_opens_history.store(opens, Ordering::Release);
    }

    /// One reading of the floor and of the nodes, listed after an answer that showed the
    /// floor high enough. A node below it that serves wrote its lease before it read the
    /// floor for the last time, and read it before it was written: a listing sent after such
    /// an answer shows it, one sent before need not. So the first time the nodes are listed
    /// after the floor's read, and beside it from then on. The floor is read each time all
    /// the same: should it be lower again, the gate is shut. Nothing here lowers the floor of an
    /// app under a node that serves it; a deleted app's node acquires nothing any more.
    async fn read_history_gate(&self) -> Result<bool, String> {
        let list = || {
            let listing = wasmkeep_cluster::upgrade::list_nodes(&self.control_keys);
            tokio::time::timeout(self.lease_attempt, listing)
        };
        let (floor, beside) = if self.floor_opens_history.load(Ordering::Acquire) {
            let (floor, listed) = tokio::join!(self.read_floor(), list());
            (floor, Some(listed))
        } else {
            (self.read_floor().await, None)
        };
        let floor = match floor {
            FloorRead::Allowed(floor) => floor,
            FloorRead::Refused(why) | FloorRead::NoAnswer(why) => {
                return Err(format!("reading the app's upgrade floor: {why}"));
            }
        };
        // The floor alone says no: no listing for that.
        if wasmkeep_cluster::upgrade::history_by_record(Ok(floor), []).is_err() {
            return Ok(false);
        }
        let listed = match beside {
            Some(listed) => listed,
            None => list().await,
        };
        let listed = match listed {
            Ok(Ok(listed)) => listed,
            Ok(Err(e)) => return Err(format!("listing the nodes: {e}")),
            Err(_) => return Err("listing the nodes: no answer".into()),
        };
        let now = super::now_ms();
        let live = listed.nodes.iter().filter(|n| {
            wasmkeep_cluster::membership::serves(n, &self.serves)
                && wasmkeep_cluster::membership::is_live(n, now, self.heartbeat_horizon_ms)
        });
        Ok(wasmkeep_cluster::upgrade::history_by_record(Ok(floor), live).is_ok())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt as _};
    use tokio::time::Instant;
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::state_root::StateRoot;

    use super::super::{ClusterConfig, LeaseConfig};
    use super::*;

    /// How long the bucket below takes for each request.
    const EACH: Duration = Duration::from_millis(50);
    const FLOOR: &str = "formats/t/default/floor";
    const NODES: &str = "nodes";

    /// A bucket that answers after [`EACH`], and keeps when each request was sent and
    /// answered.
    #[derive(Debug)]
    struct Slow {
        inner: object_store::memory::InMemory,
        sent: Mutex<Vec<(String, Instant, Instant)>>,
        /// Requests of a key that begins so fail.
        fails: Mutex<Option<&'static str>>,
        /// A listing ends with an error after its objects.
        cut_off: AtomicBool,
    }

    impl Slow {
        async fn pass(&self, key: &str) -> object_store::Result<()> {
            let sent = Instant::now();
            tokio::time::sleep(EACH).await;
            // The node's own check of the bucket: it never starts, and so sends nothing
            // beside what a test asks for.
            if key.starts_with("probe/") {
                return Err(no_answer());
            }
            let answered = Instant::now();
            let mut all = self.sent.lock().unwrap();
            all.push((key.to_owned(), sent, answered));
            match *self.fails.lock().unwrap() {
                Some(failing) if key.starts_with(failing) => Err(no_answer()),
                _ => Ok(()),
            }
        }

        fn fail(&self, keys: Option<&'static str>) {
            *self.fails.lock().unwrap() = keys;
        }

        /// The requests since the last call, in the order of their answers.
        fn taken(&self) -> Vec<(String, Instant, Instant)> {
            std::mem::take(&mut *self.sent.lock().unwrap())
        }
    }

    fn no_answer() -> object_store::Error {
        object_store::Error::Generic {
            store: "slow",
            source: "no answer".into(),
        }
    }

    impl std::fmt::Display for Slow {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Slow")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Slow {
        async fn put_opts(
            &self,
            to: &Path,
            body: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(to, body, opts).await
        }

        async fn put_multipart_opts(
            &self,
            to: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(to, opts).await
        }

        async fn get_opts(
            &self,
            from: &Path,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.pass(from.as_ref()).await?;
            self.inner.get_opts(from, opts).await
        }

        fn delete_stream(
            &self,
            keys: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(keys)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            use futures_util::StreamExt as _;
            // As it was when it was asked for.
            let sent = Instant::now();
            let key = prefix.map(ToString::to_string).unwrap_or_default();
            self.sent
                .lock()
                .unwrap()
                .push((format!("LIST {key}"), sent, sent + EACH));
            let last = self
                .cut_off
                .load(Ordering::SeqCst)
                .then(|| Err(no_answer()));
            let listed = self.inner.list(prefix);
            let end = futures_util::stream::iter(last);
            futures_util::stream::once(tokio::time::sleep(EACH))
                .flat_map(|()| futures_util::stream::empty())
                .chain(listed)
                .chain(end)
                .boxed()
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn since() -> Minor {
        wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE
    }

    async fn floor_is(slow: &Slow, floor: Minor) {
        let body = app_format::floor::encode(floor);
        slow.inner.put(&FLOOR.into(), body.into()).await.unwrap();
    }

    /// A live node of the app, that says `words`.
    async fn node_says(slow: &Slow, id: &str, words: &str) {
        let body = format!(
            "wasmkeep-node 3\nlive i-{id}\n{}\n{id}\nhttp://10.0.0.9:8080\n{}\nt/default\n\n\nserving\nsecrets\n{words}\n",
            super::super::now_ms(),
            crate::VERSION
        );
        let key = format!("nodes/{id}");
        slow.inner.put(&key.into(), body.into()).await.unwrap();
    }

    /// A node of an app whose records carry a head, at `floor`, with a peer that goes by them.
    /// A heartbeat counts for `horizon`.
    async fn node(floor: Minor, horizon: Duration) -> (Arc<Slow>, Arc<Cluster>) {
        let slow = Arc::new(Slow {
            inner: object_store::memory::InMemory::new(),
            sent: Mutex::default(),
            fails: Mutex::default(),
            cut_off: AtomicBool::new(false),
        });
        let setting = Path::from(app_format::key("", "t", "default"));
        let body = app_format::ENABLED_BODY.to_vec();
        slow.inner.put(&setting, body.into()).await.unwrap();
        floor_is(&slow, floor).await;
        node_says(&slow, "b", wasmkeep_cluster::ancestry::WORD).await;
        let store: Arc<dyn ObjectStore> = slow.clone();
        let mut config = ClusterConfig::over_one_client("a", "http://a", store);
        config.lease = LeaseConfig::new(10_000, 5_000, 2_000, 1_000).unwrap();
        config.heartbeat = (horizon - Duration::from_secs(1)) / 3;
        let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        assert_eq!(u128::from(a.heartbeat_horizon_ms), horizon.as_millis());
        assert!(a.records_heads().await.unwrap());
        slow.taken();
        (slow, a)
    }

    const TEN: Duration = Duration::from_secs(10);

    /// Lets a read begun ahead end.
    async fn a_while() {
        tokio::time::sleep(EACH * 4).await;
    }

    /// An "open" is used for one heartbeat horizon from the moment before the first request
    /// of its read, not from its answer, and also if that is shorter than an answer is used
    /// otherwise. A "shut" is used for as long as ever.
    #[tokio::test(start_paused = true)]
    async fn an_open_gate_is_used_for_a_horizon_from_before_its_read() {
        for horizon in [Duration::from_secs(4), TEN] {
            let (slow, a) = node(since(), horizon).await;
            let before = Instant::now();
            assert_eq!(a.history_by_record().await, Ok(true));
            assert!(before.elapsed() >= EACH * 3, "it took a while");
            slow.fail(Some("formats"));
            slow.taken();
            tokio::time::sleep_until(before + horizon - Duration::from_millis(1)).await;
            assert_eq!(a.history_by_record().await, Ok(true));
            assert!(slow.taken().is_empty(), "not read again");
            tokio::time::sleep_until(before + horizon).await;
            assert!(a.history_by_record().await.is_err(), "{horizon:?}");

            slow.fail(None);
            floor_is(&slow, since().previous().unwrap()).await;
            tokio::time::sleep(EACH).await;
            let before = Instant::now();
            assert_eq!(a.history_by_record().await, Ok(false));
            slow.taken();
            tokio::time::sleep_until(before + TEN - Duration::from_millis(1)).await;
            assert_eq!(a.history_by_record().await, Ok(false));
            assert!(slow.taken().is_empty(), "not read again");
        }
    }

    /// The nodes are listed after an answer that showed the floor high enough: beside the
    /// next reads of it, and after them again once it was found lower.
    #[tokio::test(start_paused = true)]
    async fn the_nodes_are_listed_after_the_floor_was_seen() {
        let (slow, a) = node(since(), TEN).await;
        let mut order = Vec::new();
        for floor in [since(), since(), since().previous().unwrap(), since()] {
            floor_is(&slow, floor).await;
            tokio::time::sleep(TEN).await;
            node_says(&slow, "b", wasmkeep_cluster::ancestry::WORD).await;
            slow.taken();
            let open = a.history_by_record().await.unwrap();
            assert_eq!(open, floor == since());
            let sent = slow.taken();
            let of = |key: &str| sent.iter().find(|(k, ..)| k == key);
            let floor = of(FLOOR).unwrap();
            order.push(of(&format!("LIST {NODES}")).map(|list| list.1 >= floor.2));
        }
        // The third read lists beside a floor that is lower by then, and says "shut".
        assert_eq!(order, [Some(true), Some(false), Some(false), Some(true)]);
    }

    /// A node of the version before writes its lease and reads the floor, and then the floor
    /// is raised, all while this node reads it: the listing shows that node.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_passed_before_the_floor_was_written_shuts_the_gate() {
        let (slow, a) = node(since().previous().unwrap(), TEN).await;
        a.history_gate_ahead();
        tokio::time::sleep(EACH / 2).await;
        node_says(&slow, "late", "witness").await;
        floor_is(&slow, since()).await;
        assert_eq!(a.history_by_record().await, Ok(false));
        let listed = slow.taken().iter().any(|(key, ..)| key == "nodes/late");
        assert!(listed, "not by the floor: it was seen raised");
    }

    /// A node that does not go by the record and is seen only later shuts the gate at the
    /// next read, which is no later than a horizon after the last one was sent.
    #[tokio::test(start_paused = true)]
    async fn a_node_seen_later_shuts_the_gate() {
        let (slow, a) = node(since(), TEN).await;
        let before = Instant::now();
        assert_eq!(a.history_by_record().await, Ok(true));
        node_says(&slow, "late", "witness").await;
        tokio::time::sleep_until(before + TEN).await;
        a.history_gate_ahead();
        assert_eq!(a.history_by_record().await, Ok(false));
    }

    /// An acquisition has the gate read before its restore asks: once for all of them, and
    /// not while the last answer will do. Between acquisitions nothing is read.
    #[tokio::test(start_paused = true)]
    async fn an_acquisition_has_the_gate_read_for_its_restore() {
        let (slow, a) = node(since(), TEN).await;
        let began = Instant::now();
        a.history_gate_ahead();
        a.history_gate_ahead();
        a_while().await;
        let asked = slow.taken();
        assert_eq!(asked.len(), 3, "floor, listing, one node: {asked:?}");
        a.history_gate_ahead();
        assert_eq!(a.history_by_record().await, Ok(true));
        a_while().await;
        assert!(slow.taken().is_empty(), "the answer is used");
        // Near its end, before a restore could still use it.
        tokio::time::sleep_until(began + TEN * 9 / 10).await;
        a.history_gate_ahead();
        a_while().await;
        assert_eq!(slow.taken().len(), 3);
        tokio::time::sleep(TEN * 6).await;
        assert!(slow.taken().is_empty(), "nobody asked");
        // The restore waits for the rest of the read, not for another.
        a.history_gate_ahead();
        let (floor_and_list, now) = (EACH, Instant::now());
        tokio::time::sleep(floor_and_list).await;
        assert_eq!(a.history_by_record().await, Ok(true));
        assert_eq!(now.elapsed(), EACH * 2);
        assert_eq!(slow.taken().len(), 3);
    }

    /// A "shut" read ahead of the record says nothing of one that may be of an open gate.
    #[tokio::test(start_paused = true)]
    async fn a_shut_gate_read_ahead_is_read_again_for_a_record_of_an_open_one() {
        let (slow, a) = node(since().previous().unwrap(), TEN).await;
        a.history_gate_ahead();
        a_while().await;
        floor_is(&slow, since()).await;
        assert_eq!(a.history_by_record().await, Ok(false), "as it was read");
        assert_eq!(a.history_by_record_now().await, Ok(true));
        // One under way when it is asked was sent before the question too.
        floor_is(&slow, since().previous().unwrap()).await;
        tokio::time::sleep(TEN).await;
        a.history_gate_ahead();
        tokio::time::sleep(EACH / 2).await;
        let asked = tokio::spawn({
            let a = Arc::clone(&a);
            async move { a.history_by_record_now().await }
        });
        tokio::time::sleep(EACH * 3 / 4).await;
        floor_is(&slow, since()).await;
        node_says(&slow, "b", wasmkeep_cluster::ancestry::WORD).await;
        assert_eq!(asked.await.unwrap(), Ok(true));
    }

    /// A listing that fails, that ends before its end, or of which an object was not read is
    /// no answer: not one without other nodes.
    #[tokio::test(start_paused = true)]
    async fn a_listing_without_its_end_is_no_answer() {
        for ahead in [false, true] {
            let (slow, a) = node(since(), TEN).await;
            node_says(&slow, "late", "witness").await;
            let ask = async || {
                tokio::time::sleep(TEN).await;
                if ahead {
                    a.history_gate_ahead();
                }
                a.history_by_record().await
            };
            slow.cut_off.store(true, Ordering::SeqCst);
            assert!(ask().await.is_err(), "{ahead}: cut off");
            slow.cut_off.store(false, Ordering::SeqCst);
            slow.fail(Some("nodes/late"));
            assert!(ask().await.is_err(), "{ahead}: a node not read");
            slow.fail(None);
            assert_eq!(ask().await, Ok(false), "{ahead}");
            slow.cut_off.store(true, Ordering::SeqCst);
            assert_eq!(ask().await, Ok(false), "{ahead}: a \"shut\" stands");
        }
    }

    /// While every read of the gate fails, "shut" stands and "open" does not for long.
    #[tokio::test(start_paused = true)]
    async fn an_open_gate_that_cannot_be_read_again_is_no_answer_after_a_while() {
        let horizon = Duration::from_secs(35);
        let mut gate = HistoryGate::default();
        assert!(gate.answer(horizon, None).is_err(), "never read");
        let at = tokio::time::Instant::now();
        gate.read = Some((at, true));
        assert_eq!(gate.answer(horizon, None), Ok(true));
        tokio::time::advance(horizon).await;
        gate.failed = Some((tokio::time::Instant::now(), "listing the nodes".into()));
        assert_eq!(gate.answer(horizon, None), Ok(true), "the last moment");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(gate.answer(horizon, None), Err("listing the nodes".into()));
        gate.read = Some((at, false));
        assert_eq!(gate.answer(horizon, None), Ok(false));
        // For a record that may be of an open gate, not one from before the question.
        assert_eq!(gate.answer(horizon, Some(at)), Ok(false));
        let after = Some(at + Duration::from_millis(1));
        assert_eq!(gate.answer(horizon, after), Err("listing the nodes".into()));
    }
}
