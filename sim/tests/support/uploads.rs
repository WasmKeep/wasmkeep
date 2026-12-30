//! The simulated bucket as the shared upload has it (`wasmkeep_cluster::tenure::Uploads`), and
//! what a simulation knows beside it of the lease that each request is sent under.
//!
//! No simulation has an app that takes an object only once it was looked at, as one whose
//! state is encrypted does (`HistoryStore::looks_first`): that branch of an upload has the
//! server's tests alone.

#![allow(dead_code)] // each simulation uses part of it

use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use madsim::time::Instant;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock};
use wasmkeep_cluster::tenure::{Failure, HistoryStore, LeaseView, NodeValidity, Note};
use wasmkeep_sim::driver::SimTimer;

use crate::bucket::{EpBucket, Terms};

/// How often a request is refused for good, as by a bucket whose rights were changed.
const REFUSES_ONE_IN: u64 = 40;

/// What a request is sent under in `epoch` of the lease that `validity` is of.
pub(crate) fn terms<C>(validity: &Arc<NodeValidity<C, SimTimer>>, epoch: u64) -> Terms
where
    C: Clock + Send + Sync + 'static,
{
    let validity = Arc::clone(validity);
    Terms {
        // The rule itself, not the code that asks it.
        over: Arc::new(move || !validity.get().valid_in(epoch, validity.now())),
        until: None,
    }
}

/// An actor's history in the bucket, for one upload.
pub(crate) struct History<'a> {
    bucket: &'a EpBucket,
    /// Of the next request.
    terms: RefCell<Terms>,
    until: Instant,
    /// One request in so many is refused for good, and never applied; none if 0.
    pub(crate) refuses_one_in: Cell<u64>,
    /// The bucket said that it has the object.
    pub(crate) landed: Cell<bool>,
    /// An attempt without an answer had landed, and was read back.
    pub(crate) read_back: Cell<bool>,
}

impl<'a> History<'a> {
    /// For an upload of `view`'s hold that has `time` from now on. A process that is paused
    /// for all of it, and whose lease is valid yet, still sends the first request, and gives
    /// it up at once; but none after that.
    pub(crate) fn new<C>(
        bucket: &'a EpBucket,
        view: &LeaseView<C, SimTimer>,
        time: Duration,
    ) -> Self
    where
        C: Clock + Send + Sync + 'static,
    {
        Self {
            bucket,
            terms: RefCell::new(terms(&view.validity, view.epoch)),
            until: Instant::now() + time,
            refuses_one_in: Cell::new(REFUSES_ONE_IN),
            landed: Cell::new(false),
            read_back: Cell::new(false),
        }
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>, Failure> {
        match self.bucket.get(key).await {
            Ok(Some((body, _))) => Ok(body),
            Ok(None) => Err(Failure::Missing("not there".into())),
            Err(e) => Err(Failure::Other(format!("{e:?}"))),
        }
    }
}

impl HistoryStore for History<'_> {
    type Key = String;
    type Object = Vec<u8>;
    type Bytes = Vec<u8>;
    type Refused = Infallible;

    fn bytes(object: &Vec<u8>) -> &[u8] {
        object
    }

    fn create<'s>(
        &'s self,
        key: &'s String,
        object: &'s Vec<u8>,
    ) -> Result<impl Future<Output = Result<(), Failure>>, Infallible> {
        Ok(async move {
            let again = Terms {
                until: Some(self.until),
                ..self.terms.borrow().clone()
            };
            let terms = self.terms.replace(again);
            let refuses = self.refuses_one_in.get();
            if refuses > 0 && madsim::rand::random::<u64>().is_multiple_of(refuses) {
                madsim::time::sleep(Duration::from_millis(5)).await;
                return Err(Failure::Definite("403".into()));
            }
            match self.bucket.create_under(&terms, key, object).await {
                Ok(()) => {
                    self.landed.set(true);
                    Ok(())
                }
                Err(BucketError::Conflict) => Err(Failure::Exists),
                Err(e) => Err(Failure::Other(format!("{e:?}"))),
            }
        })
    }

    async fn size(&self, key: &String) -> Result<u64, Failure> {
        let body = self.get(key).await?;
        Ok(u64::try_from(body.len()).unwrap_or(u64::MAX))
    }

    async fn read(&self, key: &String, max: u64) -> Result<Option<Vec<u8>>, Failure> {
        let body = self.get(key).await?;
        let fits = u64::try_from(body.len()).is_ok_and(|len| len <= max);
        Ok(fits.then_some(body))
    }

    fn looks_first(&self) -> bool {
        false
    }

    async fn taken(&self, key: &String) -> Result<bool, Failure> {
        self.get(key).await.map(|_| true)
    }

    fn note(&self, _what: &'static str, _key: &String, note: Note<'_>) {
        if matches!(note, Note::Landed) {
            self.landed.set(true);
            self.read_back.set(true);
        }
    }
}
