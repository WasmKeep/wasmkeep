//! The host side of the `wasmkeep:actor` world: what a guest can call
//! (storage, alarms, calls, env, WebSockets), and running database work
//! within an event's limits.

use super::*;

/// Why a guest call was cut short.
#[derive(Debug, Clone, Copy)]
pub(super) enum Cut {
    /// It ran past the per-event wall-clock limit.
    Wall(Duration),
    /// This node's lease on the actor ran out while it ran: another node
    /// may own the actor now, so this one must stop.
    Lease,
    /// An asynchronous batched upload failed during this event.
    Replica,
    /// A clean stop reached its deadline during a batched hold's event
    /// (ADR 0034, section 10).
    Stop,
}

impl std::fmt::Display for Cut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wall(d) => write!(f, "exceeded the {d:?} wall-clock limit"),
            Self::Replica => f.write_str("stopped: replication stopped"),
            Self::Stop => f.write_str("stopped: the node's clean stop reached its deadline"),
            Self::Lease => f.write_str("stopped: this node's lease on the actor ran out"),
        }
    }
}

/// How long a boundary in the middle of a gated event waits to start its
/// capture (ADR 0067, section 1).
const BOUNDARY_WAIT: Duration = Duration::from_millis(100);

/// When an event is to end. Read once, for all that stop it then: two clocks
/// started one after the other would have it over for one and not the other.
#[derive(Debug, Clone, Copy)]
pub(super) struct Ends {
    at: tokio::time::Instant,
    wall: Duration,
}

impl Ends {
    /// An event that begins now and may take `wall`.
    pub(super) fn after(wall: Duration) -> Self {
        let now = tokio::time::Instant::now();
        // Without an end, as good as: a year.
        let year = Duration::from_secs(365 * 24 * 3600);
        let at = now.checked_add(wall).unwrap_or_else(|| now + year);
        Self { at, wall }
    }
}

/// Sees what a guest's event waits for, each time its future is pending: its
/// SQL, or nothing but to go on computing, or something else, and then
/// another event may have its turn ([`wasmkeep_storage::LongTurns`]).
#[derive(Debug)]
pub(super) struct Waits(Option<(wasmkeep_runtime::CpuMeter, wasmkeep_storage::EventSql)>);

impl Waits {
    pub(super) fn new(meter: &wasmkeep_runtime::CpuMeter, host: &ActorHost) -> Self {
        let sql = host.db.as_ref().map(|db| db.event_sql());
        Self(sql.map(|sql| (meter.clone(), sql)))
    }

    /// For what has no SQL.
    #[cfg(test)]
    pub(super) fn nothing() -> Self {
        Self(None)
    }

    /// The event's future is pending.
    fn pending(&self) {
        if let Some((meter, sql)) = &self.0
            && !meter.gave_way()
        {
            sql.waits();
        }
    }
}

/// Runs a guest call under the wall-clock limit and, in a cluster, only
/// while this node holds the actor's lease. Dropping the call stops the
/// guest; callers treat a cut like a trap and discard the instance.
pub(super) async fn limit<F: std::future::Future>(
    ends: Ends,
    waits: Waits,
    held: Option<&Held>,
    f: F,
) -> Result<F::Output, Cut> {
    let expiry = held.map(|h| h.lease().expiry());
    let lease = held.map(|h| h.lease().view());
    let may_act = move || {
        lease
            .as_ref()
            .is_none_or(crate::cluster::LeaseView::is_valid)
    };
    let batched = held.filter(|h| h.writes().shares_uploads());
    let flag = match batched {
        Some(h) => match h.replica() {
            Some(r) => Some(r.lock().await.failure_flag()),
            None => None,
        },
        None => None,
    };
    // A batched hold's event ends at a clean stop's deadline, so the stop
    // counts what it drops before the node lets its actors go; a strict
    // one runs on as before (ADR 0034, section 10).
    let stop = batched.map(|h| h.lease().stop_reached());
    let stopping = async move {
        match stop {
            Some(s) => s.await,
            None => std::future::pending().await,
        }
    };
    let cut = |reason: &str| {
        crate::metrics::inc(&crate::metrics::METRICS.cuts.get(&[("reason", reason)]));
    };
    let f = async move {
        tokio::select! {
            biased;
            () = stopping => {
                cut("stop");
                Err(Cut::Stop)
            }
            r = f => Ok(r),
            // After the guest: asked only if that is pending.
            () = std::future::poll_fn(|_| {
                waits.pending();
                std::task::Poll::Pending
            }) => unreachable!("it never ends"),
        }
    };
    let lease_gone = async move {
        match expiry {
            Some(e) => e.await,
            None => std::future::pending().await,
        }
    };
    let guest = crate::sql_queue::DEADLINE.scope(Some(ends.at), f);
    // Pin the scoped guest once. The lease view outlives its cancellation.
    let guest = std::pin::pin!(guest);
    limit_with_failure(ends, &may_act, lease_gone, flag, guest).await?
}

/// What ends the guest is looked at before the guest, each time the event is
/// polled: woken together (after a pause of the process, say), a guest polled
/// first would go on beside the actor's next owner, with an outgoing request
/// for instance. `may_act` is asked besides `lease_gone`: on another thread the
/// guest can be polled before the runtime has fired the timer of the lease's
/// end. All of them end the event, so none can keep the guest from running.
async fn limit_with_failure<F: std::future::Future>(
    ends: Ends,
    may_act: impl Fn() -> bool,
    lease_gone: impl std::future::Future<Output = ()>,
    flag: Option<tokio::sync::watch::Receiver<Option<crate::replica::Stop>>>,
    f: F,
) -> Result<F::Output, Cut> {
    let replica_stopped = async move {
        if let Some(mut flag) = flag
            && flag
                .wait_for(|s| s.as_ref().is_some_and(|s| s.batched))
                .await
                .is_ok()
        {
            return;
        }
        std::future::pending::<()>().await;
    };
    let cut = |reason: &str| {
        crate::metrics::inc(&crate::metrics::METRICS.cuts.get(&[("reason", reason)]));
    };
    let mut f = std::pin::pin!(f);
    let guest = std::future::poll_fn(|cx| {
        if may_act() {
            f.as_mut().poll(cx).map(Some)
        } else {
            std::task::Poll::Ready(None)
        }
    });
    tokio::select! {
        biased;
        () = replica_stopped => {
            cut("replica");
            Err(Cut::Replica)
        }
        () = lease_gone => {
            cut("lease");
            Err(Cut::Lease)
        }
        r = tokio::time::timeout_at(ends.at, guest) => match r {
            Ok(Some(done)) => Ok(done),
            Ok(None) => {
                cut("lease");
                Err(Cut::Lease)
            }
            Err(_) => {
                cut("wall");
                Err(Cut::Wall(ends.wall))
            }
        },
    }
}

/// An actor's database moved into work for the blocking pool, until the
/// work runs ([`Self::run`]). Dropped before that, the work never ran:
/// only a runtime shutting down does that, its pool cancelling the work
/// still queued or refusing work spawned once it shut down (no code here
/// aborts a blocking task, the one other way). The process is ending, and
/// the batched hold of the state that asked for the work may not have
/// been dropped yet: the database forgets that hold before it closes
/// ([`ActorDb::forget_hold_unrun`]), closing as at a crash, without a
/// checkpoint, rather than trip the check that guards a close under a
/// live hold (#757). Work that ran keeps that check whole.
#[derive(Debug)]
pub(super) struct Unrun(Option<ResidentDb>);

impl Unrun {
    pub(super) fn new(db: ResidentDb) -> Self {
        Self(Some(db))
    }

    /// The database, as the work starts.
    pub(super) fn run(mut self) -> ResidentDb {
        match self.0.take() {
            Some(db) => db,
            // Only `new` makes one, and only this consumes it.
            None => unreachable!("an unrun database is taken once"),
        }
    }
}

impl Drop for Unrun {
    fn drop(&mut self) {
        if let Some(mut db) = self.0.take() {
            db.forget_hold_unrun();
        }
    }
}

/// Runs `f` on the store's database on a blocking thread.
/// Runs `f` on the actor's database on this thread: only for host
/// bookkeeping known to be quick (a meta row, the alarm row, ending a
/// transaction). Guest SQL, captures and snapshots go through [`with_db`].
pub(super) fn with_db_inline<T>(
    store: &mut Store<ActorHost>,
    f: impl FnOnce(&mut ActorDb) -> T,
) -> wasmtime::Result<T> {
    let db = store
        .data_mut()
        .db
        .as_mut()
        .ok_or_else(|| wasmtime::format_err!("actor database unavailable"))?;
    Ok(f(db))
}

pub(super) async fn with_db<T: Send + 'static>(
    store: &mut Store<ActorHost>,
    f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
) -> wasmtime::Result<T> {
    store.data_mut().with_db(f).await
}

/// What a call that runs the guest's SQL holds until its worker is done.
struct SqlRight {
    /// Of the app's share of the node's threads.
    _thread: crate::sql_threads::SqlThread,
    /// One of the app's own, if it has a cap (`max-sql-in-flight`).
    _slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

enum DbWork {
    Host,
    Guest(SqlRight),
}

/// What the guest gives `response-outparam.set`.
type GuestAnswer = Result<
    wasmtime::component::Resource<wasmtime_wasi_http::p2::types::HostOutgoingResponse>,
    wasmtime_wasi_http::p2::bindings::http::types::ErrorCode,
>;

type ResponseResult =
    Result<Response<HyperOutgoingBody>, wasmtime_wasi_http::p2::bindings::http::types::ErrorCode>;

impl ActorHost {
    pub(super) fn response_outparam(
        &mut self,
        sender: oneshot::Sender<ResponseResult>,
    ) -> wasmtime::Result<
        wasmtime::component::Resource<wasmtime_wasi_http::p2::types::HostResponseOutparam>,
    > {
        let stop = self.replica_stop.clone();
        self.http()
            .new_response_outparam_from_callback(move |response| {
                let response = if crate::replica::stopped(stop.as_ref()) {
                    Err(
                        wasmtime_wasi_http::p2::bindings::http::types::ErrorCode::InternalError(
                            Some("replication stopped".into()),
                        ),
                    )
                } else {
                    response
                };
                let _ = sender.send(response);
            })
    }

    fn replication_stopped(&self) -> bool {
        crate::replica::stopped(self.replica_stop.as_ref())
    }

    fn check_replication(&self) -> wasmtime::Result<()> {
        if self.replication_stopped() {
            wasmtime::bail!("replication stopped");
        }
        Ok(())
    }

    fn stopped_sql(&self) -> Option<SqlError> {
        self.replication_stopped().then(|| SqlError {
            kind: SqlErrorKind::Internal,
            message: REPLICATION_STOPPED.into(),
        })
    }

    /// `exec-durable` without the timing (see the `storage::Host` impl).
    pub(super) async fn exec_durable_untimed(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> wasmtime::Result<Result<u64, SqlError>> {
        let params = params.into_iter().map(to_db).collect::<Vec<_>>();
        let Some(slot) = self.replica.clone() else {
            let r = self
                .with_guest_db(move |db| db.exec_durable(&sql, &params))
                .await?;
            return Ok(r.map_err(from_db_error));
        };
        // A gated hold: `exec`, and a boundary (ADR 0067, section 3). `ok`
        // once committed on this node: nobody outside learns of it before
        // the bucket has it, since all that leaves waits at the gate.
        if self.gate().is_some() {
            let changed = self
                .with_guest_db(move |db| db.exec_commit(&sql, &params))
                .await?;
            self.gate_touched();
            self.gate_transaction().await;
            self.gate_boundary().await;
            if !self.open_bodies.is_empty() {
                self.gate_after_statement().await?;
            }
            return Ok(changed.map_err(from_db_error));
        }
        // A batched hold: `exec` and then `flush` (ADR 0034, section 4).
        if let Some(slot) = self.batched_slot() {
            let changed = self
                .with_guest_db(move |db| db.exec_commit(&sql, &params))
                .await?;
            let changed = match changed {
                Ok(n) => n,
                Err(e) => return Ok(Err(from_db_error(e))),
            };
            return Ok(self.flush_batched(slot).await.map(|()| changed));
        }
        // In a cluster, durable means uploaded while the lease was valid:
        // the commit is not fsynced locally as well. A node trusts a local
        // file again only if it is exactly the bucket's head
        // (`Replica::restore`), so nothing rests on what the disk kept.
        //
        // The right to run first: what waits for the replica does not wait
        // for that too. The replica may stop meanwhile: it is asked below.
        let right = self.sql_right().await?;
        let mut replica = slot.lock().await;
        if let Some(reason) = replica.failed() {
            // The local database may be ahead of the bucket: run nothing
            // more until the actor is restored.
            return Ok(Err(SqlError {
                kind: SqlErrorKind::Internal,
                message: format!("replication stopped ({reason}); retry"),
            }));
        }
        // A transaction allows only COMMIT here. Read the host's alarm
        // rows after the guest worker has returned its slot.
        let changed = match self
            .guest_with_right(right, move |db| db.exec_commit(&sql, &params))
            .await?
        {
            Ok(n) => n,
            Err(e) => return Ok(Err(from_db_error(e))),
        };
        let db = self
            .db
            .as_mut()
            .ok_or_else(|| wasmtime::format_err!("actor database unavailable"))?;
        debug_assert!(!db.in_transaction());
        let alarm = match db.alarm() {
            Ok(alarm) => alarm,
            Err(e) => return Ok(Err(from_db_error(e))),
        };
        let indexed = match db.meta(ALARM_INDEXED_KEY) {
            Ok(meta) => meta.as_deref().and_then(alarm_index::parse_meta),
            Err(e) => return Ok(Err(from_db_error(e))),
        };
        // The upload carries every change of the event so far, a pending
        // alarm included: list it in the bucket's index first (as `finish`
        // does), under a fresh key and this replica's generation (held
        // under its lock), and record that with the same upload.
        let mut retired = None;
        if let Some((cluster, address)) = self.alarm_index.clone()
            && alarm_index::needs_publish_within(
                indexed.as_ref(),
                alarm,
                super::alarm_delivery::keep_window(&cluster),
            )
        {
            let generation = replica.generation();
            let entry = match alarm {
                Some(at) => match cluster.put_new_alarm_entry(&address, at, generation).await {
                    Ok(entry) => Some(entry),
                    Err(e) => {
                        replica.fail(format!("alarm index: {e}"));
                        return Ok(Err(SqlError {
                            kind: SqlErrorKind::Internal,
                            message: format!("committed locally but not durable: alarm index: {e}"),
                        }));
                    }
                },
                None => None,
            };
            let value = alarm_index::to_meta(entry.as_ref());
            self.with_db(move |db| db.set_meta(ALARM_INDEXED_KEY, &value))
                .await?
                .map_err(|e| wasmtime::format_err!("alarm index: {e}"))?;
            let epoch = replica.lease_epoch();
            retired = indexed.map(|p| (cluster, address, p, generation, epoch));
        }
        if let Err(e) = self.ship_committed(&mut replica).await? {
            return Ok(Err(SqlError {
                kind: SqlErrorKind::Internal,
                message: format!("committed locally but not durable: {e}"),
            }));
        }
        // The entry the upload replaced, now that the bucket has the change
        // (R2), unless a newer owner wrote it (R3). Acknowledged on a
        // witness (ADR 0046), the bucket may not have it yet: the entry
        // stays, as one whose removal failed does.
        if let Some((cluster, address, previous, generation, epoch)) = retired
            && replica.backlog_empty()
            && alarm_index::may_delete(&previous, generation)
        {
            super::alarm_delivery::delete_behind(&cluster, &address, vec![previous], epoch).await;
        }
        Ok(Ok(changed))
    }

    /// `storage.flush` (ADR 0034, section 4) for a strict class and a
    /// single node. A strict class uploads every event's writes before the
    /// next event starts, so what is not yet durable is this event's writes
    /// so far: shipped here in one upload, as `exec-durable` ships them
    /// after its commit (a pending alarm listed in the index first), or
    /// nothing at all when there are none. On a single node the WAL is
    /// fsynced, plain commits included. Refused inside an open transaction.
    pub(super) async fn flush_untimed(&mut self) -> wasmtime::Result<Result<(), SqlError>> {
        let Some(slot) = self.replica.clone() else {
            let r = self.with_db(ActorDb::sync_committed).await?;
            return Ok(r.map_err(from_db_error));
        };
        if let Some(slot) = self.batched_slot() {
            return Ok(self.flush_batched(slot).await);
        }
        let mut replica = slot.lock().await;
        let outcome = self
            .with_db(|db| {
                if let Err(e) = db.flushable() {
                    return Ok(Err(from_db_error(e)));
                }
                let alarm = db.alarm().map_err(from_db_error)?;
                let indexed = db
                    .meta(ALARM_INDEXED_KEY)
                    .map_err(from_db_error)?
                    .as_deref()
                    .and_then(alarm_index::parse_meta);
                Ok(Ok((alarm, indexed)))
            })
            .await?;
        let (alarm, indexed) = match outcome {
            Ok(Ok(v)) => v,
            Ok(Err(refused)) | Err(refused) => return Ok(Err(refused)),
        };
        if let Some(reason) = replica.failed() {
            // The local database may be ahead of the bucket: nothing is
            // shipped until the actor is restored.
            return Ok(Err(SqlError {
                kind: SqlErrorKind::Internal,
                message: format!("{REPLICATION_STOPPED} ({reason})"),
            }));
        }
        let stopped = |e: &dyn std::fmt::Display| SqlError {
            kind: SqlErrorKind::Internal,
            message: format!("{REPLICATION_STOPPED}: {e}"),
        };
        // As `exec-durable`: a pending alarm is listed in the bucket's
        // index before the upload that carries it, under a fresh key and
        // this replica's generation, and the upload records that.
        let mut retired = None;
        if let Some((cluster, address)) = self.alarm_index.clone()
            && alarm_index::needs_publish_within(
                indexed.as_ref(),
                alarm,
                super::alarm_delivery::keep_window(&cluster),
            )
        {
            let generation = replica.generation();
            let entry = match alarm {
                Some(at) => match cluster.put_new_alarm_entry(&address, at, generation).await {
                    Ok(entry) => Some(entry),
                    Err(e) => {
                        replica.fail(format!("alarm index: {e}"));
                        return Ok(Err(stopped(&format_args!("alarm index: {e}"))));
                    }
                },
                None => None,
            };
            let value = alarm_index::to_meta(entry.as_ref());
            self.with_db(move |db| db.set_meta(ALARM_INDEXED_KEY, &value))
                .await?
                .map_err(|e| wasmtime::format_err!("alarm index: {e}"))?;
            let epoch = replica.lease_epoch();
            retired = indexed.map(|p| (cluster, address, p, generation, epoch));
        }
        if let Err(e) = self.ship_committed(&mut replica).await? {
            return Ok(Err(stopped(&e)));
        }
        // Its meaning does not change in a tenure with a witness (ADR
        // 0046): the bucket holds every write committed before the call.
        if let Err(e) = replica.drain_backlog(None).await {
            return Ok(Err(stopped(&e)));
        }
        if let Some((cluster, address, previous, generation, epoch)) = retired
            && alarm_index::may_delete(&previous, generation)
        {
            super::alarm_delivery::delete_behind(&cluster, &address, vec![previous], epoch).await;
        }
        Ok(Ok(()))
    }

    /// A batched hold's `flush` (ADR 0034, section 4), and the flush of its
    /// `exec-durable` once the statement committed: a pending alarm's entry
    /// named first (recorded in `ALARM_INDEXED_KEY` before the boundary, and
    /// listed by the segment's upload task before the segment, section 9),
    /// then every commit so far flushed through the uploader, until the
    /// event's wall less one second. Refused inside a transaction.
    async fn flush_batched(&mut self, slot: SharedReplica) -> Result<(), SqlError> {
        let read = self
            .with_db(|db| {
                db.flushable()?;
                let alarm = db.alarm()?;
                let indexed = db
                    .meta(ALARM_INDEXED_KEY)?
                    .as_deref()
                    .and_then(alarm_index::parse_meta);
                Ok((alarm, indexed))
            })
            .await
            .map_err(|e| uploads::FlushError::Stopped(format!("{e:#}")).to_sql())?;
        let (alarm, indexed) = read.map_err(from_db_error)?;
        self.name_alarm_entry(&slot, alarm, indexed).await?;
        let (until, completion) = match &self.batched {
            Some(b) => (b.flush_until, Some(b.completion.clone())),
            None => (tokio::time::Instant::now(), None),
        };
        let started = std::time::Instant::now();
        let flushed = uploads::flush_through(
            &slot,
            &mut uploads::DbAt::Host(self),
            completion.as_ref(),
            until,
        )
        .await;
        crate::metrics::METRICS
            .flush_seconds
            .observe(started.elapsed());
        flushed.map_err(|e| e.to_sql())
    }

    /// Before a boundary of a batched hold inside an event (a `flush`, or
    /// one of a gated hold's own): the entry for the committed alarm `alarm`
    /// is named and recorded in `ALARM_INDEXED_KEY`, where the database
    /// names `indexed` and that does not list it (as the event's end does,
    /// with the same window). The boundary marked next then names it, and
    /// its segment's upload task lists it before the segment (ADR 0034,
    /// section 9): the bucket never holds an alarm that no entry lists,
    /// whether the event ends or not. No request, and nothing at all while
    /// the alarm is where its entry says. A failure stops replication.
    async fn name_alarm_entry(
        &mut self,
        slot: &SharedReplica,
        alarm: Option<u64>,
        indexed: Option<alarm_index::Entry>,
    ) -> Result<(), SqlError> {
        let Some((cluster, _)) = self.alarm_index.clone() else {
            return Ok(());
        };
        let window = super::alarm_delivery::keep_window(&cluster);
        if !alarm_index::needs_publish_within(indexed.as_ref(), alarm, window) {
            return Ok(());
        }
        let generation = slot.lock().await.generation();
        let named = alarm.map(|at| cluster.name_alarm_entry(at, generation));
        let failed = match named.transpose() {
            Ok(entry) => {
                let value = alarm_index::to_meta(entry.as_ref());
                let wrote = self
                    .with_db(move |db| db.set_meta(ALARM_INDEXED_KEY, &value))
                    .await;
                if matches!(wrote, Ok(Ok(()))) {
                    return Ok(());
                }
                "alarm index: recording the entry failed".to_owned()
            }
            Err(e) => format!("alarm index: {e}"),
        };
        slot.lock().await.fail(failed.clone());
        Err(uploads::FlushError::Stopped(failed).to_sql())
    }

    /// The gate of the running event's hold, if it is gated (ADR 0067).
    pub(super) fn gate(&self) -> Option<&crate::replica::Gate> {
        self.batched.as_ref()?.gate.as_ref()
    }

    /// The guest's database may have changed, or a transaction may be open
    /// (ADR 0067, section 1): what the host takes from the guest from now
    /// on has the next boundary as its position.
    pub(super) fn gate_touched(&self) {
        if let Some(gate) = self.gate() {
            gate.touched();
        }
    }

    /// Tells the gate whether the guest's connection is inside an open
    /// transaction now: a body that fills its room behind one cannot go
    /// before the commit, and is refused (ADR 0067, section 2).
    async fn gate_transaction(&mut self) {
        let Some(gate) = self.gate().cloned() else {
            return;
        };
        if self.drain_db().await.is_ok()
            && let Some(db) = self.db.as_ref()
        {
            gate.transaction(db.in_transaction());
        }
    }

    /// A boundary where the database stands, under a gated hold, and its
    /// upload begun if none is under way. Nothing inside an open
    /// transaction: no boundary can be marked there, and what is taken
    /// meanwhile waits for the next one. A failure stops replication, and
    /// that cuts the event.
    pub(super) async fn gate_boundary(&mut self) {
        let Some(batched) = &self.batched else {
            return;
        };
        if batched.gate.is_none() {
            return;
        }
        let (until, completion) = (batched.flush_until, batched.completion.clone());
        let Some(slot) = self.replica.clone() else {
            return;
        };
        if self.drain_db().await.is_err() || self.db.as_ref().is_none_or(|db| db.in_transaction()) {
            return;
        }
        // An alarm this event set or moved is named before the boundary, as
        // a flush names it: the segment that ends here can land, and open
        // the gate for an answer, while the event runs on, and the node can
        // die before the event's end would have named it (ADR 0009,
        // amendment of 2026-12-31). Unreadable, nothing may ship.
        let read = self
            .with_db(|db| {
                let indexed = db.meta(ALARM_INDEXED_KEY);
                indexed.and_then(|indexed| Ok((db.alarm()?, indexed)))
            })
            .await;
        let Ok(Ok((alarm, indexed))) = read else {
            let unreadable = "alarm index: the alarm or its entry is unreadable";
            slot.lock().await.fail(unreadable);
            return;
        };
        let indexed = indexed.as_deref().and_then(alarm_index::parse_meta);
        if self.name_alarm_entry(&slot, alarm, indexed).await.is_err() {
            return;
        }
        // The guest waits here for no upload, and for room in the node's
        // budget only a moment: without room the capture is the upload
        // task's when the segment in flight lands, or the event's end's.
        let until = until.min(tokio::time::Instant::now() + BOUNDARY_WAIT);
        let mut db = uploads::DbAt::Host(self);
        let _ = uploads::boundary_here(&slot, &mut db, Some(&completion), until).await;
    }

    /// After a statement of the guest, or a host function that writes its
    /// database, under a gated hold: the database may have changed. While
    /// something that the guest can still write into is open, the commit
    /// is in the bucket before the guest runs on; else, once the guest has
    /// set its answer, each commit is a boundary.
    pub(super) async fn gate_after_statement(&mut self) -> wasmtime::Result<()> {
        if self.gate().is_none() {
            return Ok(());
        }
        Box::pin(self.after_gated_statement()).await
    }

    async fn after_gated_statement(&mut self) -> wasmtime::Result<()> {
        self.gate_touched();
        self.gate_transaction().await;
        if !self.open_bodies.is_empty() {
            return self
                .flush_in_place(
                    "a statement while the body of a request is still open",
                    "Finish the body before the transaction, or commit before you take the body.",
                )
                .await;
        }
        if self.batched.as_ref().is_some_and(|b| b.answer_set) {
            self.gate_boundary().await;
        }
        Ok(())
    }

    /// ADR 0067, section 2: `function` of `interface` is about to take
    /// something out of the actor. Under a gated hold the bucket has every
    /// commit of the actor before that, or nothing leaves and the event
    /// ends here: inside an open transaction, where nothing can be
    /// flushed, and when the flush fails. Under every other hold this does
    /// nothing. The first thing that a host function on the waiting side
    /// of [`wasmkeep_wit::ways_out::TABLE`] does.
    pub(crate) async fn leaving(
        &mut self,
        interface: &'static str,
        function: &'static str,
    ) -> wasmtime::Result<()> {
        use wasmkeep_wit::ways_out::{self, Way};
        let way = ways_out::way(interface, function);
        debug_assert!(
            way.is_some_and(Way::waits),
            "{interface} {function} is not on the waiting side"
        );
        if self.gate().is_none() {
            return Ok(());
        }
        let call = format!("`{}`", ways_out::spoken(interface, function));
        self.flush_in_place(&call, "Commit or roll back before you call out.")
            .await?;
        // What is asked for can be another actor that waits for room, so
        // the event waits for it without any (the amendment of 2027-01-01,
        // rule 6).
        if let Some(room) = self.batched.as_ref().and_then(|b| b.room.as_ref()) {
            room.leaves();
        }
        Ok(())
    }

    /// The body of a request of the guest's own was taken: it can be
    /// written into from now on, through `wasi:io/streams`, until it is
    /// finished.
    pub(super) fn body_opened(&mut self, body: u32) {
        self.open_bodies.insert(body);
    }

    /// A body ended. One that is dropped without that stays counted, until
    /// the instance goes or a later body of its number ends.
    pub(super) fn body_finished(&mut self, body: u32) {
        self.open_bodies.remove(&body);
    }

    /// Every commit so far in the bucket, under a gated hold, or the event
    /// ends: `what` could not go on.
    async fn flush_in_place(&mut self, what: &str, advice: &str) -> wasmtime::Result<()> {
        // The actor was deleted in this event, durably: nothing is left
        // that is not in the bucket.
        if self.deleted.is_some() {
            return Ok(());
        }
        let Some(slot) = self.batched_slot() else {
            return Ok(());
        };
        self.drain_db().await?;
        if self.db.as_ref().is_none_or(|db| db.in_transaction()) {
            wasmtime::bail!(
                "{what} inside an open transaction: this class holds back what leaves the \
                 actor until its writes are durable (writes = \"gated\"), and an open \
                 transaction cannot be made durable. {advice} Nothing was sent."
            );
        }
        self.flush_batched(slot).await.map_err(|e| {
            wasmtime::format_err!(
                "{what}: the writes before it are not durable ({}); nothing was sent",
                e.message
            )
        })
    }

    /// The guest sets its answer (ADR 0067, section 1): a boundary here,
    /// so that the answer waits for the commits before it and for no
    /// later one.
    pub(super) async fn answer_set(&mut self) {
        if let Some(batched) = self.batched.as_mut() {
            batched.answer_set = true;
        }
        self.gate_boundary().await;
    }

    /// Room for what the guest answers (ADR 0067, amendment of 2027-01-01,
    /// rules 3, 6 and 11), before the host takes it: waits for it if it is
    /// not free, without any meanwhile. Nothing under a hold that is not
    /// gated. The words of an error are cut before that wait.
    pub(super) async fn room_to_answer(&mut self, response: GuestAnswer) -> GuestAnswer {
        let Some(room) = self.batched.as_ref().and_then(|b| b.room.clone()) else {
            return response;
        };
        let (head, response) = match response {
            Ok(response) => {
                // Without it the library's function says what is wrong.
                let Ok(found) = self.table.get(&response) else {
                    return Ok(response);
                };
                let head = super::gated::answer::head_bytes(found.headers.iter());
                (Some(head), Ok(response))
            }
            Err(code) => (None, Err(super::gated::answer::cut_code(code))),
        };
        let left = match (&self.batched, &self.replica) {
            (Some(batched), Some(slot)) => {
                Some(uploads::Left::new(batched.completion.clone(), slot))
            }
            _ => None,
        };
        room.room_to_answer(head, || {
            if let Some(left) = &left {
                left.capture();
            }
        })
        .await;
        response
    }

    /// The batched hold's replica, if the running event's hold is batched.
    fn batched_slot(&self) -> Option<SharedReplica> {
        self.batched.as_ref()?;
        self.replica.clone()
    }

    /// `egress` is the class's hooks, taken here rather than defaulted so a
    /// store never exists outside the node's real egress budget, even for
    /// the moment between construction and setup.
    pub(super) fn new(
        db: ResidentDb,
        sockets: Arc<Sockets>,
        egress: crate::egress::EgressHooks,
    ) -> Self {
        Self {
            checked_seq: None,
            init_version: None,
            opening: None,
            wasi: crate::egress::guest_wasi(),
            http: crate::guest_tables::http_ctx(),
            table: crate::guest_tables::resource_table(),
            db: Some(db),
            pending_db: None,
            sql_queue: None,
            delete_requested: false,
            deleted: None,
            delete_retry: false,
            deleter: None,
            delivering_alarm: false,
            call: None,
            sockets,
            replica: None,
            replica_stop: None,
            alarm_index: None,
            batched: None,
            open_bodies: std::collections::BTreeSet::new(),
            egress,
            sql_threads: crate::sql_threads::SqlThreads::default(),
            env: Arc::default(),
            blob: crate::blobs::host::Caller::new(
                None,
                crate::blobs::Namespace::front(),
                crate::blobs::host::Gate::Unheld,
            ),
            pg_tx: crate::connect::pg_tx::EventTransactions::default(),
        }
    }

    /// An event, or an instance's start, begins: its SQL stops at `ends`,
    /// whether [`limit`], given the same, has run by then or not.
    pub(super) fn begins(&mut self, ends: Ends) {
        if let Some(db) = self.db.as_mut() {
            // The one instant for both: the same clock, unless a test paused
            // Tokio's, and then the event's cut alone ends it.
            db.event_ends_at(ends.at.into_std());
        }
    }

    pub(super) async fn with_db<T: Send + 'static>(
        &mut self,
        f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
    ) -> wasmtime::Result<T> {
        self.dispatch_db(DbWork::Host, f).await
    }

    async fn dispatch_db<T: Send + 'static>(
        &mut self,
        kind: DbWork,
        f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
    ) -> wasmtime::Result<T> {
        self.drain_db().await?;
        let db = self
            .db
            .take()
            .ok_or_else(|| wasmtime::format_err!("actor database unavailable"))?;
        let (result, received) = oneshot::channel();
        // Captures may start an upload from this blocking worker. Carry the
        // initiating event explicitly; Tokio task locals do not cross it.
        let context = crate::traces::current();
        db.event_sql().used(true);
        let work = Unrun::new(db);
        self.pending_db = Some(tokio::task::spawn_blocking(move || {
            let mut db = work.run();
            // Cancellation can win after dispatch but before this thread
            // starts. Host cleanup must still run. A running guest keeps
            // its slot and its thread through the last instruction of the job.
            let _right = match kind {
                DbWork::Guest(_) if result.is_closed() => return db,
                DbWork::Guest(right) => Some(right),
                DbWork::Host => None,
            };
            let out = crate::traces::with_context(context, || f(&mut db));
            let _ = result.send(out);
            db
        }));
        self.drain_db().await?;
        Ok(received.await?)
    }

    /// Waits for what a call that runs the guest's SQL needs: the app's own
    /// slot first, then a thread of its share. Always in this order, and a turn
    /// ([`wasmkeep_storage::LongTurns`]) only on that thread: whoever has one of
    /// the three never waits for an earlier one. So a call that waits for a slot
    /// takes no thread from the other apps, and an event that keeps its turn from
    /// its last statement leaves it while it waits here ([`Waits`]).
    async fn sql_right(&mut self) -> wasmtime::Result<SqlRight> {
        // A call that was cut may still have this event's slot.
        self.drain_db().await?;
        let slot = match &self.sql_queue {
            Some(queue) => Some(queue.acquire().await?),
            None => None,
        };
        let likely_long = self.db.as_ref().is_some_and(|db| db.likely_long());
        Ok(SqlRight {
            _thread: self.sql_threads.thread(likely_long).await,
            _slot: slot,
        })
    }

    /// [`Self::with_db`] for a call that runs the guest's SQL: cancelled (its
    /// event was cut), the statement running stops at its next check, and
    /// what waits for the database does not wait for the statement's own
    /// limits. The host's statements in `f`, and after it, are not stopped.
    /// Boxed: the event's future, which holds this one, stays small.
    pub(super) fn with_guest_db<T: Send + 'static>(
        &mut self,
        f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
    ) -> futures_util::future::BoxFuture<'_, wasmtime::Result<T>> {
        Box::pin(async move {
            let right = self.sql_right().await?;
            self.guest_with_right(right, f).await
        })
    }

    /// [`Self::with_guest_db`], once it may run.
    async fn guest_with_right<T: Send + 'static>(
        &mut self,
        right: SqlRight,
        f: impl FnOnce(&mut ActorDb) -> T + Send + 'static,
    ) -> wasmtime::Result<T> {
        self.drain_db().await?;
        // Dropped with this future, it stops the statement.
        let cut = self.db.as_mut().map(|db| db.statement_cut());
        let out = self.dispatch_db(DbWork::Guest(right), f).await;
        // The event's time is over: no more of the guest is to run, to
        // answer as if it were not. Its [`limit`] drops this future, now
        // or when it gets to run.
        if self.db.as_ref().is_some_and(|db| db.event_is_over()) {
            std::future::pending::<()>().await;
        }
        if let Some(cut) = cut {
            cut.finished();
        }
        out
    }

    /// Captures what was committed since the last capture, a capture that
    /// failed reading a file tried again first ([`super::state::capture_retry`]),
    /// and ships it: `Ok` means that every commit so far is durable
    /// ([`crate::replica::Replica::ship_captured`]).
    pub(super) async fn ship_committed(
        &mut self,
        replica: &mut crate::replica::Replica,
    ) -> wasmtime::Result<Result<(), ReplicaError>> {
        let mut attempt = 0;
        loop {
            // Cut from here to the end of the upload, the changes are lost
            // although the capture moved on: the next one finds it out.
            #[cfg(feature = "test-hooks")]
            let hold = std::time::Duration::from_millis(
                super::state::CAPTURE_HOLD_MS.swap(0, std::sync::atomic::Ordering::SeqCst),
            );
            let captured = self
                .with_db(move |db| {
                    let captured = db.take_changes().map(|c| (c, db.captured_checksum()));
                    #[cfg(feature = "test-hooks")]
                    std::thread::sleep(hold);
                    captured
                })
                .await?;
            return Ok(match captured {
                Ok((changes, at)) => replica.ship_captured(changes.as_ref(), at).await,
                Err(e) => {
                    if let Some(wait) = super::state::capture_retry(attempt, &e) {
                        attempt += 1;
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                    replica.fail(format!("capture: {e}"));
                    Err(ReplicaError::Local(format!("capture: {e}")))
                }
            });
        }
    }

    pub(super) async fn drain_db(&mut self) -> wasmtime::Result<()> {
        if let Some(pending) = self.pending_db.as_mut() {
            // Borrow the handle: cancelling this await must leave it here.
            let completed = pending.await;
            self.pending_db = None;
            let db = completed?;
            db.event_sql().used(false);
            self.db = Some(db);
        }
        Ok(())
    }

    /// Ends what an event left open outside the database, at the end of
    /// every event, `finish` or not (a successful `on-init` has none).
    pub(super) fn end_event_streams(&mut self) {
        // The event's file streams stop now, and a write it left open
        // gives back its spool file and budget (ADR 0030, section 3).
        self.blob.end_event();
        // Outbound requests it left open are cut and give back their
        // permits: a response kept in a global must not hold the store's,
        // the app's and the node's budgets while the actor stays resident.
        self.egress.end_event();
        // A PostgreSQL transaction it left open is rolled back and its
        // connection given back (ADR 0032, section 6).
        self.pg_tx.end_event();
    }
}

impl WasiView for ActorHost {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for ActorHost {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.egress,
        }
    }
}

impl types::Host for ActorHost {}

/// What a storage call gets once the actor deleted itself durably in this
/// event (ADR 0028).
fn deleted_in_this_event() -> SqlError {
    SqlError {
        kind: SqlErrorKind::NotAllowed,
        message: "the actor was deleted in this event".into(),
    }
}

/// How every `internal` from `storage.flush` starts once replication has
/// stopped (ADR 0034, section 4), as `exec-durable`'s refusal after a
/// failure starts.
pub(crate) const REPLICATION_STOPPED: &str = "replication stopped";

/// How a batched class's `storage.flush` starts its `internal` when the
/// event's wall ran out while the upload went on (ADR 0034, section 4).
/// A strict class never answers it, its upload being inline.
pub(crate) const STILL_UPLOADING: &str = "not durable: still uploading";

/// A durable delete not known to be durable.
fn not_durable(e: impl std::fmt::Display) -> SqlError {
    SqlError {
        kind: SqlErrorKind::Internal,
        message: format!("the delete is not known to be durable: {e}; retry"),
    }
}

impl ActorHost {
    /// `delete-self-durable` (ADR 0028): deletes the actor inside the call.
    /// In a cluster the reset (an empty database, carrying the operator
    /// delete marker) is uploaded on the replica's head, as `exec-durable`
    /// uploads; on a single node the files are removed and the directory
    /// fsynced. The rest of a delete happens when the event ends.
    async fn delete_durably(&mut self) -> wasmtime::Result<Result<(), SqlError>> {
        if self.deleted.is_some() {
            return Ok(Ok(()));
        }
        if self.delete_retry {
            return Ok(self.remove_files_durably().await);
        }
        let (in_tx, carried, restored, incarnation) = self
            .with_db(|db| {
                (
                    db.in_transaction(),
                    db.meta(OPERATOR_DELETE_KEY),
                    db.meta(OPERATOR_RESTORE_KEY),
                    db.meta(BLOB_INCARNATION_KEY),
                )
            })
            .await?;
        if in_tx {
            return Ok(Err(SqlError {
                kind: SqlErrorKind::NotAllowed,
                message: "delete-self-durable inside a transaction: commit or roll back first"
                    .into(),
            }));
        }
        let Some(slot) = self.replica.clone() else {
            // One node: the files go now. The database is closed first; if
            // removing them fails it stays closed (storage refused), a
            // retry removes them, and the end of the event deletes the
            // actor as `delete-self` would.
            self.drain_db().await?;
            self.db = None;
            self.delete_requested = true;
            self.delete_retry = true;
            self.blob.deleted();
            self.life_ended();
            return Ok(self.remove_files_durably().await);
        };
        // A batched hold resets only at its acknowledged head (ADR 0034,
        // section 7): everything committed so far is flushed first, a
        // pending alarm listed in the index before it (as `flush` does); a
        // flush that fails or runs out answers `internal`, and calling this
        // again is safe.
        if let Some(batched) = self.batched_slot()
            && let Err(e) = self.flush_batched(batched).await
        {
            return Ok(Err(not_durable(e.message)));
        }
        let mut replica = slot.lock().await;
        if let Some(reason) = replica.failed() {
            return Ok(Err(not_durable(format!("replication stopped ({reason})"))));
        }
        // Not known durable from here on: replication stops, as after a
        // failed `exec-durable`, and the actor is restored by its next
        // event.
        let carried = match carried {
            Ok(v) => v,
            Err(e) => {
                replica.fail(format!("delete-self-durable: {}", e.message));
                return Ok(Err(not_durable(e.message)));
            }
        };
        let Some((storage, address)) = self.deleter.clone() else {
            replica.fail("delete-self-durable: no database to delete");
            return Ok(Err(not_durable("no database to delete")));
        };
        // The incarnation this delete ends, and the next one (ADR 0030):
        // never defaulted from a value that cannot be read.
        let old_incarnation = match incarnation
            .map_err(|e| e.message)
            .and_then(|v| wasmkeep_cluster::blob_sweep::incarnation_of(v.as_deref()))
        {
            Ok(v) => v,
            Err(e) => {
                replica.fail(format!("delete-self-durable: {e}"));
                return Ok(Err(not_durable(e)));
            }
        };
        let new_incarnation = match crate::blobs::random_id() {
            Ok(v) => v,
            Err(e) => return Ok(Err(not_durable(format!("{e:?}")))),
        };
        // A new delete carries its immutable reset position. Restore replay
        // checks that object's bucket time even if this marker could not be read.
        let restored = restored.unwrap_or_default();
        let replacement = format!(
            "delete {} {} {}",
            replica.head().txid.saturating_add(1),
            crate::alarm::now_ms_i64(),
            replica.generation()
        );
        let new_for_reset = new_incarnation.clone();
        let built = tokio::task::spawn_blocking(move || {
            empty_database_snapshot(
                &storage,
                &address,
                carried.as_deref(),
                restored.as_deref(),
                &replacement,
                &new_for_reset,
            )
        })
        .await;
        let all = match built {
            Ok(Ok(all)) => all,
            Ok(Err(e)) => {
                replica.fail(format!("delete-self-durable: {e}"));
                return Ok(Err(not_durable(e)));
            }
            Err(e) => {
                replica.fail(format!("delete-self-durable: {e}"));
                return Ok(Err(not_durable(e)));
            }
        };
        // The sweep record first (ADR 0030, section 5): in the bucket
        // before any byte of the reset, or no delete.
        let address = self.deleter.as_ref().map(|(_, a)| a.clone());
        let recorded = match (&address, self.blob.handle()) {
            (Some(a), Some(blobs)) if blobs.on_a_bucket() => blobs
                .write_record(
                    a.class(),
                    a.name(),
                    &old_incarnation,
                    wasmkeep_cluster::blob_sweep::State::Pending,
                )
                .await
                .map_err(|e| format!("writing the sweep record: {e}")),
            // Files are off on this bucket: none to sweep.
            (Some(_), Some(_)) => Ok(()),
            // No service to write the record with: no delete.
            _ => Err("no service to write the sweep record with".to_owned()),
        };
        if let Err(e) = recorded {
            crate::metrics::delete_failed("self_durable");
            return Ok(Err(not_durable(e)));
        }
        // On failure the replica is marked failed: the event's end gives
        // the actor up, and its next event restores what the bucket has.
        // The record stays `pending`, for the sweep pass to judge.
        if let Err(e) = replica.ship_reset(all.clone()).await {
            crate::metrics::delete_failed("self_durable");
            return Ok(Err(not_durable(e)));
        }
        // Acknowledged under a valid hold: the old namespace is swept.
        if self.blob.hold_valid()
            && let (Some(a), Some(blobs)) = (address, self.blob.handle())
        {
            crate::blobs::sweep::sweep_after_delete(
                blobs,
                a.class().to_owned(),
                a.name().to_owned(),
                old_incarnation,
            );
        }
        self.blob.deleted();
        self.life_ended();
        crate::metrics::deleted("self_durable");
        self.delete_requested = true;
        self.deleted = Some(Some(all));
        // ADR 0067: no reset follows at the event's end, also if the event
        // called `delete-self` before: what waits for one may go.
        if let Some(gate) = self.gate() {
            gate.reset_recorded();
        }
        Ok(Ok(()))
    }

    /// The event goes on after its actor's durable delete: its later calls
    /// are not the deleted life's, and the next one has no incarnation yet.
    fn life_ended(&mut self) {
        if let Some(call) = self.call.as_mut() {
            call.incarnation = None;
        }
    }

    /// One node: removes the closed database's files and fsyncs their
    /// directory. Only once that worked is the actor deleted.
    async fn remove_files_durably(&mut self) -> Result<(), SqlError> {
        let Some((storage, address)) = self.deleter.clone() else {
            return Err(not_durable("no database to delete"));
        };
        let target = address.clone();
        let removed = tokio::task::spawn_blocking(move || {
            storage.delete_durably(target.class(), target.name())
        })
        .await;
        let failed = match removed {
            Ok(Ok(())) => {
                // The database named the incarnation; the next one draws
                // another, and the old files go now.
                if let Some(blobs) = self.blob.handle() {
                    blobs
                        .remove_local(address.class(), address.name(), None)
                        .await;
                }
                crate::metrics::deleted("self_durable");
                self.delete_retry = false;
                self.deleted = Some(None);
                return Ok(());
            }
            Ok(Err(e)) => format!("{e:#}"),
            Err(e) => e.to_string(),
        };
        crate::metrics::delete_failed("self_durable");
        Err(not_durable(failed))
    }
}

impl storage::Host for ActorHost {
    async fn exec(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> wasmtime::Result<Result<u64, SqlError>> {
        if let Some(error) = self.stopped_sql() {
            return Ok(Err(error));
        }
        if self.deleted.is_some() || self.delete_retry {
            return Ok(Err(deleted_in_this_event()));
        }
        let params = params.into_iter().map(to_db).collect::<Vec<_>>();
        let r = self.with_guest_db(move |db| db.exec(&sql, &params)).await?;
        self.gate_after_statement().await?;
        Ok(r.map_err(from_db_error))
    }

    async fn exec_durable(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> wasmtime::Result<Result<u64, SqlError>> {
        if let Some(error) = self.stopped_sql() {
            return Ok(Err(error));
        }
        if self.deleted.is_some() || self.delete_retry {
            return Ok(Err(deleted_in_this_event()));
        }
        let started = std::time::Instant::now();
        let result = self.exec_durable_untimed(sql, params).await;
        if matches!(result, Ok(Ok(_))) {
            crate::metrics::METRICS
                .durable_write_seconds
                .observe(started.elapsed());
        }
        result
    }

    async fn query(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> wasmtime::Result<Result<Rows, SqlError>> {
        if let Some(error) = self.stopped_sql() {
            return Ok(Err(error));
        }
        if self.deleted.is_some() || self.delete_retry {
            return Ok(Err(deleted_in_this_event()));
        }
        let params = params.into_iter().map(to_db).collect::<Vec<_>>();
        let r = self
            .with_guest_db(move |db| db.query(&sql, &params))
            .await?;
        // A statement given to `query` may write.
        self.gate_after_statement().await?;
        Ok(r.map(|rows| Rows {
            columns: rows.columns,
            values: rows
                .values
                .into_iter()
                .map(|row| row.into_iter().map(from_db).collect())
                .collect(),
        })
        .map_err(from_db_error))
    }

    async fn delete_self(&mut self) -> wasmtime::Result<()> {
        self.check_replication()?;
        self.delete_requested = true;
        // ADR 0067: what the event answers from now on speaks of the
        // delete, and waits until the reset is recorded. After a durable
        // delete it is, and no other follows.
        if self.deleted.is_none()
            && let Some(gate) = self.gate()
        {
            gate.deleting();
        }
        Ok(())
    }

    async fn delete_self_durable(&mut self) -> wasmtime::Result<Result<(), SqlError>> {
        if let Some(error) = self.stopped_sql() {
            return Ok(Err(error));
        }
        self.delete_durably().await
    }

    async fn flush(&mut self) -> wasmtime::Result<Result<(), SqlError>> {
        if let Some(error) = self.stopped_sql() {
            return Ok(Err(error));
        }
        if self.deleted.is_some() || self.delete_retry {
            return Ok(Err(deleted_in_this_event()));
        }
        self.flush_untimed().await
    }
}

impl alarms::Host for ActorHost {
    async fn set_alarm(&mut self, at: u64) -> wasmtime::Result<()> {
        self.check_replication()?;
        if self.deleted.is_some() || self.delete_retry {
            return Ok(()); // the actor was deleted in this event
        }
        let delivering = self.delivering_alarm;
        self.with_db(move |db| {
            db.set_alarm(at)?;
            if delivering {
                db.set_meta(ALARM_TOUCHED_KEY, "1")?;
            }
            db.set_meta(ALARM_FAILURES_KEY, "0")
        })
        .await?
        .map_err(|e| wasmtime::format_err!("set-alarm: {e}"))?;
        self.gate_after_statement().await?;
        Ok(())
    }

    async fn get_alarm(&mut self) -> wasmtime::Result<Option<u64>> {
        self.check_replication()?;
        if self.deleted.is_some() || self.delete_retry {
            return Ok(None);
        }
        // Inside `on-alarm`, the alarm being delivered is consumed: none
        // until the handler sets or clears one, then its own setting (ADR
        // 0009, amendment of 2026-11-20).
        let delivering = self.delivering_alarm;
        self.with_db(move |db| {
            if delivering && db.meta(ALARM_TOUCHED_KEY)?.is_none() {
                return Ok(None);
            }
            db.alarm()
        })
        .await?
        .map_err(|e| wasmtime::format_err!("get-alarm: {e}"))
    }

    async fn clear_alarm(&mut self) -> wasmtime::Result<()> {
        self.check_replication()?;
        if self.deleted.is_some() || self.delete_retry {
            return Ok(());
        }
        let delivering = self.delivering_alarm;
        self.with_db(move |db| {
            db.clear_alarm()?;
            if delivering {
                db.set_meta(ALARM_TOUCHED_KEY, "1")?;
            }
            db.set_meta(ALARM_FAILURES_KEY, "0")
        })
        .await?
        .map_err(|e| wasmtime::format_err!("clear-alarm: {e}"))?;
        self.gate_after_statement().await?;
        Ok(())
    }
}

impl actors::Host for ActorHost {
    async fn call(
        &mut self,
        address: String,
        request: CallRequest,
    ) -> wasmtime::Result<Result<CallResponse, CallError>> {
        self.check_replication()?;
        self.leaving(wasmkeep_wit::ways_out::ACTORS, "call").await?;
        let Some(ctx) = self.call.clone() else {
            return Ok(Err(CallError::Failed("no call context".into())));
        };
        let Some(service) = ctx.service.as_ref().and_then(std::sync::Weak::upgrade) else {
            return Ok(Err(CallError::Failed("node is shutting down".into())));
        };
        let target = match service.call_target(ctx.me.tenant(), &address) {
            Ok(target) => target,
            Err(e) => return Ok(Err(e)),
        };
        // Its deadline passed: the event keeps the rest of its wall to
        // answer (ADR 0025).
        let limit = ctx
            .deadline
            .saturating_duration_since(tokio::time::Instant::now());
        if limit.is_zero() {
            return Ok(Err(CallError::Timeout));
        }
        Ok(service
            .call(
                &ctx.caller(),
                &ctx.chain,
                target,
                request,
                limit,
                &BodyBudget::one(),
            )
            .await)
    }

    async fn self_address(&mut self) -> wasmtime::Result<actors::ActorAddress> {
        // Installed before every guest call, `on-init` included.
        let me = self
            .call
            .as_ref()
            .map(|c| c.me.clone())
            .ok_or_else(|| wasmtime::format_err!("self-address: no event in progress"))?;
        Ok(actors::ActorAddress {
            tenant: me.tenant().to_owned(),
            class: me.class().to_owned(),
            name: me.name().to_owned(),
        })
    }
}

impl calls::Host for ActorHost {
    /// ADR 0025: every entry is an `actors.call` from this actor, with the
    /// chain one call would carry, all started at once, under the event's
    /// call deadline and one response budget.
    async fn call_many(
        &mut self,
        calls: Vec<(String, CallRequest)>,
    ) -> wasmtime::Result<Vec<Result<CallResponse, CallError>>> {
        self.check_replication()?;
        self.leaving(wasmkeep_wit::ways_out::CALLS, "call-many")
            .await?;
        if let Some(refused) = refuse_batch(&calls) {
            return Ok(refused);
        }
        let failed = |m: &str| {
            Ok(calls
                .iter()
                .map(|_| Err(CallError::Failed(m.to_owned())))
                .collect())
        };
        let Some(ctx) = self.call.clone() else {
            return failed("no call context");
        };
        let Some(service) = ctx.service.as_ref().and_then(std::sync::Weak::upgrade) else {
            return failed("node is shutting down");
        };
        let deadline = ctx.deadline;
        let caller = ctx.caller();
        let budget = BodyBudget::one();
        let entries = calls.into_iter().map(|(address, request)| {
            let service = Arc::clone(&service);
            let (caller, ctx, budget) = (&caller, &ctx, &budget);
            async move {
                let target = service.call_target(ctx.me.tenant(), &address)?;
                let limit = deadline.saturating_duration_since(tokio::time::Instant::now());
                if limit.is_zero() {
                    return Err(CallError::Timeout);
                }
                service
                    .call(caller, &ctx.chain, target, request, limit, budget)
                    .await
            }
        });
        Ok(futures_util::future::join_all(entries).await)
    }
}

impl env::Host for ActorHost {
    async fn get(&mut self, name: String) -> wasmtime::Result<Option<String>> {
        // The host's own, before the class's values, which every actor of the
        // class shares (ADR 0058, section 1.1).
        if name.starts_with(crate::env::HOST_PREFIX) {
            if name == wasmkeep_sdk::jobs::HOST_JOB {
                return Ok(self
                    .call
                    .as_ref()
                    .and_then(|ctx| ctx.service.as_ref()?.upgrade()?.current_job(&ctx.me)));
            }
            let incarnation = self.call.as_ref().and_then(|c| c.incarnation.as_deref());
            return Ok(incarnation
                .filter(|_| name == crate::env::HOST_INCARNATION)
                .map(str::to_owned));
        }
        Ok(self.env.get(&name).cloned())
    }
}

impl wasmkeep_wit::wasmkeep::connect::types::Host for ActorHost {}

impl crate::connect::pg_tx::TxHost for ActorHost {
    fn tx_table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }

    fn tx_event(&mut self) -> &mut crate::connect::pg_tx::EventTransactions {
        &mut self.pg_tx
    }

    /// As [`Self::connect`]: refused as `unavailable("not held")` once
    /// this node stopped replicating the actor.
    fn tx_caller(
        &self,
    ) -> Result<
        (
            Option<Arc<crate::connect::AppConnectors>>,
            String,
            tokio::time::Instant,
        ),
        crate::connect::Failure,
    > {
        if self.replication_stopped() {
            return Err(crate::connect::Failure::Unavailable("not held".into()));
        }
        let Some(ctx) = self.call.as_ref() else {
            return Err(crate::connect::Failure::Unavailable("not held".into()));
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        Ok((connectors, ctx.me.class().to_owned(), ctx.deadline))
    }
}

impl ActorHost {
    /// One connector call of this actor (ADR 0032, section 5): refused as
    /// `unavailable("not held")` once this node stopped replicating the
    /// actor; otherwise run under its class and its event's call deadline.
    async fn connect(
        &mut self,
        binding: &str,
        work: crate::connect::pool::Work,
        options: &pg::Options,
    ) -> Result<crate::connect::pool::Answer, pg::Error> {
        if self.replication_stopped() {
            return Err(crate::connect::not_held());
        }
        // Not on a binding whose connection this event holds for a
        // transaction (ADR 0032, section 6).
        self.pg_tx
            .check_plain_call(binding)
            .map_err(crate::connect::Failure::into_wit)?;
        let Some(ctx) = self.call.clone() else {
            return Err(crate::connect::not_held());
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        crate::connect::call(
            connectors,
            ctx.me.class(),
            ctx.deadline,
            binding,
            work,
            options,
        )
        .await
    }
}

impl ActorHost {
    /// One Redis call of this actor: as [`Self::connect`].
    async fn connect_redis(
        &mut self,
        binding: &str,
        work: crate::connect::pool::Work,
        options: &wit_redis::Options,
    ) -> Result<crate::connect::pool::Answer, crate::connect::Failure> {
        if self.replication_stopped() {
            return Err(crate::connect::Failure::Unavailable("not held".into()));
        }
        let Some(ctx) = self.call.clone() else {
            return Err(crate::connect::Failure::Unavailable("not held".into()));
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        crate::connect::call_redis(
            connectors,
            ctx.me.class(),
            ctx.deadline,
            binding,
            work,
            options,
        )
        .await
    }
}

use wasmkeep_wit::wasmkeep::connect::redis as wit_redis;

impl wit_redis::Host for ActorHost {
    async fn command(
        &mut self,
        binding: String,
        args: Vec<Vec<u8>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<Result<wit_redis::Reply, wit_redis::Error>> {
        self.leaving(wasmkeep_wit::ways_out::REDIS, "command")
            .await?;
        let work = crate::connect::pool::Work::Command(args);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::reply)
            .map_err(crate::connect::Failure::into_redis))
    }

    async fn pipeline(
        &mut self,
        binding: String,
        commands: Vec<Vec<Vec<u8>>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<
        Result<
            Vec<Result<wit_redis::Reply, String>>,
            wasmkeep_wit::wasmkeep::connect::types::ConnectError,
        >,
    > {
        self.leaving(wasmkeep_wit::ways_out::REDIS, "pipeline")
            .await?;
        let work = crate::connect::pool::Work::Pipeline(commands);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::replies)
            .map_err(crate::connect::Failure::into_connect))
    }

    async fn atomic(
        &mut self,
        binding: String,
        commands: Vec<Vec<Vec<u8>>>,
        options: wit_redis::Options,
    ) -> wasmtime::Result<
        Result<
            Vec<Result<wit_redis::Reply, String>>,
            wasmkeep_wit::wasmkeep::connect::types::ConnectError,
        >,
    > {
        self.leaving(wasmkeep_wit::ways_out::REDIS, "atomic")
            .await?;
        let work = crate::connect::pool::Work::Atomic(commands);
        Ok(self
            .connect_redis(&binding, work, &options)
            .await
            .map(crate::connect::replies)
            .map_err(crate::connect::Failure::into_connect))
    }
}

use wasmkeep_wit::wasmkeep::connect::mysql as wit_mysql;

impl ActorHost {
    /// One MySQL call of this actor: as [`Self::connect`].
    async fn connect_mysql(
        &mut self,
        binding: &str,
        call: crate::connect::mysql::Call,
        options: &wit_mysql::Options,
    ) -> Result<crate::connect::mysql::Answer, wit_mysql::Error> {
        if self.replication_stopped() {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_mysql());
        }
        let Some(ctx) = self.call.clone() else {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_mysql());
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        crate::connect::call_mysql(
            connectors,
            ctx.me.class(),
            ctx.deadline,
            binding,
            call,
            options,
        )
        .await
    }
}

impl wit_mysql::Host for ActorHost {
    async fn query(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_mysql::Value>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<wit_mysql::Rows, wit_mysql::Error>> {
        self.leaving(wasmkeep_wit::ways_out::MYSQL, "query").await?;
        let call = crate::connect::mysql::Call::Query(wit_mysql::Statement {
            sql,
            params,
            rows: true,
        });
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::rows))
    }

    async fn exec(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_mysql::Value>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<wit_mysql::Changed, wit_mysql::Error>> {
        self.leaving(wasmkeep_wit::ways_out::MYSQL, "exec").await?;
        let call = crate::connect::mysql::Call::Exec(wit_mysql::Statement {
            sql,
            params,
            rows: false,
        });
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::changed))
    }

    async fn batch(
        &mut self,
        binding: String,
        statements: Vec<wit_mysql::Statement>,
        options: wit_mysql::Options,
    ) -> wasmtime::Result<Result<Vec<wit_mysql::Outcome>, wit_mysql::Error>> {
        self.leaving(wasmkeep_wit::ways_out::MYSQL, "batch").await?;
        let call = crate::connect::mysql::Call::Batch(statements);
        Ok(self
            .connect_mysql(&binding, call, &options)
            .await
            .map(crate::connect::mysql::outcomes))
    }
}

use wasmkeep_wit::wasmkeep::connect::nats as wit_nats;

/// A guest's message, as the NATS connector takes it.
fn nats_message(
    subject: String,
    headers: Vec<wit_nats::Header>,
    payload: Vec<u8>,
) -> crate::connect::nats::Message {
    crate::connect::nats::Message {
        subject,
        headers,
        payload,
    }
}

impl ActorHost {
    /// One NATS call of this actor: as [`Self::connect`].
    async fn connect_nats(
        &mut self,
        binding: &str,
        call: crate::connect::nats::Call,
        timeout_ms: Option<u32>,
    ) -> Result<crate::connect::nats::Answer, wit_nats::Error> {
        if self.replication_stopped() {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_nats());
        }
        let Some(ctx) = self.call.clone() else {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_nats());
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        crate::connect::call_nats(
            connectors,
            ctx.me.class(),
            ctx.deadline,
            binding,
            call,
            timeout_ms,
        )
        .await
    }

    pub(crate) async fn connect_s3(
        &mut self,
        binding: &str,
        call: crate::connect::s3::Call,
        timeout_ms: Option<u32>,
    ) -> Result<crate::connect::s3::Answer, wasmkeep_wit::wasmkeep::connect::s3::Error> {
        if self.replication_stopped() {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_s3());
        }
        let Some(ctx) = self.call.clone() else {
            return Err(crate::connect::Failure::Unavailable("not held".into()).into_s3());
        };
        let connectors = ctx
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|inner| Arc::clone(&inner.connectors));
        crate::connect::s3::call(
            connectors,
            ctx.me.class(),
            ctx.deadline,
            binding,
            call,
            timeout_ms,
        )
        .await
    }
}

impl wit_nats::Host for ActorHost {
    async fn publish(
        &mut self,
        binding: String,
        subject: String,
        headers: Vec<wit_nats::Header>,
        payload: Vec<u8>,
        options: wit_nats::PublishOptions,
    ) -> wasmtime::Result<Result<Option<wit_nats::Ack>, wit_nats::Error>> {
        self.leaving(wasmkeep_wit::ways_out::NATS, "publish")
            .await?;
        let call = crate::connect::nats::Call::Publish {
            message: nats_message(subject, headers, payload),
            jetstream: options.jetstream,
        };
        Ok(self
            .connect_nats(&binding, call, options.timeout_ms)
            .await
            .map(crate::connect::nats::published))
    }

    async fn request(
        &mut self,
        binding: String,
        subject: String,
        headers: Vec<wit_nats::Header>,
        payload: Vec<u8>,
        options: wit_nats::RequestOptions,
    ) -> wasmtime::Result<Result<wit_nats::Reply, wit_nats::Error>> {
        self.leaving(wasmkeep_wit::ways_out::NATS, "request")
            .await?;
        let call = crate::connect::nats::Call::Request(nats_message(subject, headers, payload));
        Ok(self
            .connect_nats(&binding, call, options.timeout_ms)
            .await
            .map(crate::connect::nats::reply))
    }
}

use wasmkeep_wit::wasmkeep::connect::postgres as pg;

impl pg::Host for ActorHost {
    async fn query(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<pg::Value>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<pg::Rows, pg::Error>> {
        self.leaving(wasmkeep_wit::ways_out::POSTGRES, "query")
            .await?;
        let work = crate::connect::pool::Work::Query(crate::connect::statement(sql, params, true));
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::rows))
    }

    async fn exec(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<pg::Value>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<u64, pg::Error>> {
        self.leaving(wasmkeep_wit::ways_out::POSTGRES, "exec")
            .await?;
        let work = crate::connect::pool::Work::Exec(crate::connect::statement(sql, params, false));
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::changed))
    }

    async fn batch(
        &mut self,
        binding: String,
        statements: Vec<pg::Statement>,
        options: pg::Options,
    ) -> wasmtime::Result<Result<Vec<pg::Outcome>, pg::Error>> {
        self.leaving(wasmkeep_wit::ways_out::POSTGRES, "batch")
            .await?;
        let work = crate::connect::pool::Work::Batch(statements);
        Ok(self
            .connect(&binding, work, &options)
            .await
            .map(crate::connect::outcomes))
    }
}

impl websockets::Host for ActorHost {
    async fn send(
        &mut self,
        conn: u64,
        msg: WsMessageWit,
    ) -> wasmtime::Result<Result<(), WsSendError>> {
        self.leaving(wasmkeep_wit::ways_out::WEBSOCKETS, "send")
            .await?;
        self.check_replication()?;
        let Some(me) = self.call.as_ref().map(|c| c.me.clone()) else {
            return Ok(Err(WsSendError::UnknownConnection));
        };
        let msg = match msg {
            WsMessageWit::Text(t) => WsMessage::text(t),
            WsMessageWit::Binary(b) => WsMessage::binary(b),
        };
        Ok(self
            .sockets
            .send(&me, conn, msg, self.opening)
            .map_err(|e| match e {
                SendError::UnknownConnection => WsSendError::UnknownConnection,
                SendError::Backpressure => WsSendError::Backpressure,
            }))
    }

    async fn close(&mut self, conn: u64, code: u16, reason: String) -> wasmtime::Result<()> {
        self.leaving(wasmkeep_wit::ways_out::WEBSOCKETS, "close")
            .await?;
        self.check_replication()?;
        if let Some(me) = self.call.as_ref().map(|c| c.me.clone()) {
            self.sockets.close(&me, conn, code, truncate_reason(reason));
        }
        Ok(())
    }

    async fn connections(&mut self) -> wasmtime::Result<Vec<u64>> {
        Ok(self
            .call
            .as_ref()
            .map(|c| self.sockets.of(&c.me, self.opening))
            .unwrap_or_default())
    }
}

pub(super) fn to_db(v: Value) -> wasmkeep_storage::SqlValue {
    use wasmkeep_storage::SqlValue as D;
    match v {
        Value::Null => D::Null,
        Value::Integer(i) => D::Integer(i),
        Value::Real(f) => D::Real(f),
        Value::Text(s) => D::Text(s),
        Value::Blob(b) => D::Blob(b),
    }
}

pub(super) fn from_db(v: wasmkeep_storage::SqlValue) -> Value {
    use wasmkeep_storage::SqlValue as D;
    match v {
        D::Null => Value::Null,
        D::Integer(i) => Value::Integer(i),
        D::Real(f) => Value::Real(f),
        D::Text(s) => Value::Text(s),
        D::Blob(b) => Value::Blob(b),
    }
}

pub(super) fn from_db_error(e: wasmkeep_storage::SqlError) -> SqlError {
    use wasmkeep_storage::SqlErrorKind as K;
    let kind = match e.kind {
        K::Syntax => SqlErrorKind::Syntax,
        K::Constraint => SqlErrorKind::Constraint,
        K::Bind => SqlErrorKind::Bind,
        K::MultipleStatements => SqlErrorKind::MultipleStatements,
        K::QuotaExceeded => SqlErrorKind::QuotaExceeded,
        K::NotAllowed => SqlErrorKind::NotAllowed,
        K::Internal => SqlErrorKind::Internal,
    };
    SqlError {
        kind,
        message: e.message,
    }
}

#[cfg(test)]
mod batched_failure_tests {
    use super::*;
    use crate::replica::{Stop, UploadFailure};

    #[tokio::test]
    async fn a_batched_failure_cuts_a_running_event_without_applying_it() {
        let (sender, flag) = tokio::sync::watch::channel(None);
        let event = async move {
            sender.send_replace(Some(Stop {
                reason: UploadFailure::Late,
                batched: true,
            }));
            std::future::pending::<()>().await;
        };
        assert!(matches!(
            limit_with_failure(
                Ends::after(Duration::from_secs(1)),
                || true,
                std::future::pending(),
                Some(flag),
                event
            )
            .await,
            Err(Cut::Replica)
        ));
    }

    #[tokio::test]
    async fn strict_failure_and_closed_watch_do_not_cut_an_event() {
        for close in [false, true] {
            let (sender, flag) = tokio::sync::watch::channel(Some(Stop {
                reason: UploadFailure::Late,
                batched: false,
            }));
            if close {
                drop(sender);
            }
            let event = async {
                tokio::task::yield_now().await;
                42
            };
            assert_eq!(
                limit_with_failure(
                    Ends::after(Duration::from_secs(1)),
                    || true,
                    std::future::pending(),
                    Some(flag),
                    event
                )
                .await
                .unwrap(),
                42
            );
        }
    }

    /// An event whose guest and whose lease's end wake together: the guest
    /// is not run again, whichever of the two the runtime saw first, the
    /// lease's timer not fired yet (`timer` false) included.
    #[tokio::test]
    async fn a_guest_does_not_run_on_once_its_lease_ran_out() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for timer in [true, false] {
            for _ in 0..64 {
                let (gone, ran_on) = (AtomicBool::new(false), AtomicBool::new(false));
                let (end, ended) = tokio::sync::oneshot::channel::<()>();
                let (gone, ran_on) = (&gone, &ran_on);
                let event = async move {
                    // The guest waits; the lease ends; both are woken.
                    gone.store(true, Ordering::SeqCst);
                    if timer {
                        let _ = end.send(());
                    } else {
                        std::mem::forget(end);
                    }
                    tokio::task::yield_now().await;
                    ran_on.store(true, Ordering::SeqCst);
                };
                let lease_gone = async move {
                    let _ = ended.await;
                };
                let may_act = || timer || !gone.load(Ordering::SeqCst);
                let cut = limit_with_failure(
                    Ends::after(Duration::from_secs(1)),
                    may_act,
                    lease_gone,
                    None,
                    event,
                )
                .await;
                assert!(matches!(cut, Err(Cut::Lease)), "timer {timer}: {cut:?}");
                assert!(!ran_on.load(Ordering::SeqCst), "the guest ran on");
            }
        }
    }
}
