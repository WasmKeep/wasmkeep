//! Key-value storage built from actors ([ADR 0015]).
//!
//! Keys are spread over a fixed number of **shard actors** of one class
//! (`<class>/shard-0` .. `shard-<n-1>`), chosen by a hash of the key. Each
//! shard keeps its keys in its own SQLite database, so every operation on a
//! key is strongly consistent: the shard runs one event at a time.
//!
//! - The shard class is a component that exports [`Shard`] (or calls
//!   [`shard`]'s functions from its own code).
//! - Callers use a [`Client`], which reaches the shard with `actors.call`.
//!
//! ```ignore
//! // The shard class (its own component, deployed as class `kv`):
//! use wasmkeep_sdk::kv::Shard;
//! wasmkeep_sdk::export!(Shard);
//!
//! // Any other actor:
//! let kv = wasmkeep_sdk::kv::Client::new("kv", 8);
//! let version = kv.put("user:42", b"Ada")?;
//! let entry = kv.get("user:42")?;                      // Some(Entry { .. })
//! kv.compare_and_set("user:42", Some(version), b"Ada L.")?; // Err(Conflict) if it changed
//! ```
//!
//! A front has the clients too (`default-features = false`); the shards are actors,
//! and need the `actor` feature.
//!
//! Limits, stated plainly: one shard handles one operation at a time, so
//! throughput per shard is about one durable write per bucket round trip
//! (a [`PutOptions::local`] write skips that wait); there are no
//! transactions across keys; and the shard count is part of the data layout
//! (changing it moves keys, so it needs a migration). The [`Client`] API is
//! the stable part: a platform primitive could serve the same calls later.
//!
//! [`Client::on_map`] is the same API over a map of ranges instead of a
//! fixed count ([ADR 0049], preview): its shards are [`MappedShard`] actors,
//! with their own table, hash and names. A fixed-count class is not a map.
//!
//! [ADR 0015]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0015-kv-and-queues-as-sdk-patterns.md
//! [ADR 0049]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0049-sharding-on-the-directory.md

// The shards' half of what goes over the wire has no user in a front.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;

use crate::directory::{self, Map};
#[cfg(feature = "actor")]
use crate::http::{self, IncomingRequest, Method, ResponseOutparam};
use crate::now_ms;
pub use crate::shard::Route;
use crate::shard::{Failure, Io, Live, Names, Reply, covers_once, parse_refusal, routed};
use crate::wire::{self, Reader, Writer};
#[cfg(feature = "actor")]
use crate::{SqlError, Value, params};

/// Keys are at most this long (bytes).
pub const MAX_KEY_LEN: usize = 1024;

const PREFIX: &str = "/wasmkeep-kv/v1";
const EXPECT: &str = "x-wasmkeep-kv-expect";
const TTL: &str = "x-wasmkeep-kv-ttl-ms";
const DURABLE: &str = "x-wasmkeep-kv-durable";
/// Request bodies a shard accepts: a value plus framing, under the 16 MB
/// `actors.call` cap.
const MAX_BODY: usize = 16 * 1024 * 1024;
// Version, expiry and the byte string's length.
const MAX_FRAMED_VALUE: usize = MAX_BODY - 20;
/// Largest new value, leaving space for SQL results and call framing.
pub const MAX_VALUE: usize = MAX_BODY - 64 * 1024;

/// A stored value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The bytes stored.
    pub value: Vec<u8>,
    /// Changes on every write of the key, and is never reused within a
    /// shard (not even after a delete), so a compare-and-set on an old
    /// version always loses.
    pub version: u64,
    /// When the key expires (milliseconds since the Unix epoch), if it does.
    pub expires_at: Option<u64>,
}

/// What a conditional write expects to find.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Expect {
    /// Write whatever is there.
    #[default]
    Any,
    /// Write only if the key is absent (or expired).
    Absent,
    /// Write only if the key holds this version.
    Version(u64),
}

impl Expect {
    /// Whether a key currently at `current` (`None`: absent) meets this.
    pub fn allows(self, current: Option<u64>) -> bool {
        match self {
            Expect::Any => true,
            Expect::Absent => current.is_none(),
            Expect::Version(v) => current == Some(v),
        }
    }

    fn encode(self) -> String {
        match self {
            Expect::Any => "any".into(),
            Expect::Absent => "absent".into(),
            Expect::Version(v) => v.to_string(),
        }
    }

    fn decode(s: &str) -> Option<Self> {
        match s {
            "any" => Some(Expect::Any),
            "absent" => Some(Expect::Absent),
            n => n.parse().ok().map(Expect::Version),
        }
    }
}

/// Options for [`Client::put_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutOptions {
    /// The condition the write needs (default: none).
    pub expect: Expect,
    /// Expire the key this many milliseconds after the write.
    pub ttl_ms: Option<u64>,
    /// Return only once the write is durable (`exec-durable`: in the
    /// bucket in a cluster, fsynced on one node). Default `true`.
    pub durable: bool,
}

impl Default for PutOptions {
    fn default() -> Self {
        Self {
            expect: Expect::Any,
            ttl_ms: None,
            durable: true,
        }
    }
}

impl PutOptions {
    /// A write acknowledged once committed on the shard's node, before it
    /// reaches the bucket: faster, but a node lost in that window loses it.
    pub fn local() -> Self {
        Self {
            durable: false,
            ..Self::default()
        }
    }
}

/// Why a KV operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// A conditional write found another version (or a key where it
    /// expected none).
    Conflict,
    /// The key is longer than [`MAX_KEY_LEN`].
    KeyTooLong,
    /// The shard's database refused the operation.
    Storage(String),
    /// A failed call or an uncertain write, including a missing or malformed
    /// acknowledgement. Re-read before retrying a conditional write.
    Call(String),
    /// A rejected mutation, or an unexpected answer to a read.
    Refused(u16, String),
    /// On a map: the key's range stayed refused (a change was moving it)
    /// for the client's whole retry time. The operation was not applied.
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Conflict => f.write_str("conflict: the key changed"),
            Error::KeyTooLong => write!(f, "key longer than {MAX_KEY_LEN} bytes"),
            Error::Storage(m) => write!(f, "storage: {m}"),
            Error::Call(m) => f.write_str(m),
            Error::Refused(s, m) => write!(f, "shard answered {s}: {m}"),
            Error::Closed => f.write_str("closed: the key's range is moving; try again"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(feature = "actor")]
impl From<SqlError> for Error {
    fn from(e: SqlError) -> Self {
        Error::Storage(e.to_string())
    }
}

/// The shard (0-based) that holds `key` when there are `shards` of them:
/// FNV-1a (64 bits) of the key, modulo the count. Part of the data layout:
/// it never changes.
pub fn shard_for(key: &[u8], shards: u32) -> u32 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // The remainder is below `shards`, so it fits.
    u32::try_from(hash % u64::from(shards.max(1))).unwrap_or(0)
}

/// The actor name of shard `index`: `shard-<index>`.
pub fn shard_name(index: u32) -> String {
    format!("shard-{index}")
}

/// What a [`Client`] needs from the host: calls to the shards and the wall
/// clock. A seam, so the client's cache handling runs in unit tests.
trait ClientIo {
    fn call(
        &mut self,
        address: &str,
        method: &str,
        path: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<crate::actors::Response, String>;
    fn now_ms(&mut self) -> u64;
}

/// The live [`ClientIo`]: `actors.call` and the host's clock.
struct HostIo;

impl ClientIo for HostIo {
    fn call(
        &mut self,
        address: &str,
        method: &str,
        path: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<crate::actors::Response, String> {
        wire::call_known(address, method, path, headers, body)
    }
    fn now_ms(&mut self) -> u64 {
        now_ms()
    }
}

/// Reaches the shards of one class. Cheap to create; keep one per class.
#[derive(Debug, Clone)]
pub struct Client {
    class: String,
    shards: u32,
    cache_ms: u64,
}

impl Client {
    /// Keys spread over `shards` actors of `class` (at least one). Every
    /// caller must use the same count.
    pub fn new(class: &str, shards: u32) -> Self {
        Self {
            class: class.to_owned(),
            shards: shards.max(1),
            cache_ms: 0,
        }
    }

    /// Serve [`get`](Self::get) from an in-memory cache in this actor's
    /// instance when the entry was read less than `max_age_ms` ago. This
    /// client's writes update the cache. After a TTL write the next get
    /// asks the shard for the entry and its expiry. Other actors' writes
    /// show up within `max_age_ms`.
    /// The cache is shared by the instance's clients of a class: a write
    /// through any of them, cached or not, drops the key's cached entry
    /// first. It holds at most [`READ_CACHE_ENTRIES`] entries and
    /// [`READ_CACHE_BYTES`] bytes; a larger value is not cached. The cache
    /// is lost with the instance (hibernation, a failed event, a deploy).
    pub fn with_read_cache(mut self, max_age_ms: u64) -> Self {
        self.cache_ms = max_age_ms;
        self
    }

    fn address(&self, key: &[u8]) -> String {
        format!("{}/{}", self.class, shard_name(shard_for(key, self.shards)))
    }

    fn cache_key(&self, key: &[u8]) -> Vec<u8> {
        let mut k = self.class.as_bytes().to_vec();
        k.push(0);
        k.extend_from_slice(key);
        k
    }

    fn remember(&self, key: &[u8], now: u64, entry: Option<Entry>) {
        if self.cache_ms > 0 {
            CACHE.with(|c| c.borrow_mut().insert(self.cache_key(key), now, entry));
        }
    }

    /// Drops the key's cached entry, whether or not this client caches:
    /// the cache is shared by the instance's clients of the class. Every
    /// write calls it before it is sent, so no outcome (a failed call, a
    /// refusal, a malformed reply) leaves an older value cached.
    fn invalidate(&self, key: &[u8]) {
        CACHE.with(|c| c.borrow_mut().remove(&self.cache_key(key)));
    }

    /// The entry at `key`, from the read cache if one is set and fresh.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Entry>, Error> {
        self.get_on(&mut HostIo, key.as_ref())
    }

    fn get_on(&self, io: &mut impl ClientIo, key: &[u8]) -> Result<Option<Entry>, Error> {
        if self.cache_ms > 0 {
            let now = io.now_ms();
            let hit = CACHE.with(|c| c.borrow().get(&self.cache_key(key), now, self.cache_ms));
            if let Some(entry) = hit {
                return Ok(entry);
            }
        }
        self.get_fresh_on(io, key)
    }

    /// The entry at `key`, always asking the shard.
    pub fn get_fresh(&self, key: impl AsRef<[u8]>) -> Result<Option<Entry>, Error> {
        self.get_fresh_on(&mut HostIo, key.as_ref())
    }

    fn get_fresh_on(&self, io: &mut impl ClientIo, key: &[u8]) -> Result<Option<Entry>, Error> {
        check_key(key)?;
        let path = format!("{PREFIX}/k/{}", wire::hex(key));
        let now = io.now_ms();
        let response = io
            .call(&self.address(key), "GET", path, Vec::new(), Vec::new())
            .map_err(Error::Call)?;
        let entry = match response.status {
            200 => Some(decode_entry(&response.body).ok_or_else(bad_reply)?),
            206 => {
                // A legacy value fits only without framing. The first reply
                // carries its length in place of its bytes. Pin the second
                // call to this version and require the entire raw body.
                let mut entry = decode_entry(&response.body).ok_or_else(bad_reply)?;
                let size =
                    u64::from_be_bytes(entry.value.as_slice().try_into().map_err(|_| bad_reply())?);
                if size <= MAX_FRAMED_VALUE as u64 || size > MAX_BODY as u64 {
                    return Err(bad_reply());
                }
                let headers = vec![(EXPECT.to_owned(), entry.version.to_string())];
                let path = format!("{PREFIX}/k/{}", wire::hex(key));
                let raw = io
                    .call(&self.address(key), "GET", path, headers, Vec::new())
                    .map_err(Error::Call)?;
                if raw.status != 206 {
                    return Err(refused(raw.status, &raw.body));
                }
                if raw.body.len() as u64 != size {
                    return Err(bad_reply());
                }
                // Larger than the entire cache. Drop any previous entry
                // without copying another 16 MiB just to discard it.
                self.invalidate(key);
                entry.value = raw.body;
                return Ok(Some(entry));
            }
            404 => None,
            s => return Err(refused(s, &response.body)),
        };
        self.remember(key, now, entry.clone());
        Ok(entry)
    }

    /// Stores `value` at `key` (durably); returns the new version.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.put_with(key, value, PutOptions::default())
    }

    /// Stores `value` only if `key` is at `expected` (`None`: absent);
    /// [`Error::Conflict`] otherwise.
    pub fn compare_and_set(
        &self,
        key: impl AsRef<[u8]>,
        expected: Option<u64>,
        value: impl AsRef<[u8]>,
    ) -> Result<u64, Error> {
        let expect = expected.map_or(Expect::Absent, Expect::Version);
        self.put_with(
            key,
            value,
            PutOptions {
                expect,
                ..PutOptions::default()
            },
        )
    }

    /// Stores `value` at `key` with `options`; returns the new version.
    pub fn put_with(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        options: PutOptions,
    ) -> Result<u64, Error> {
        self.put_on(&mut HostIo, key.as_ref(), value.as_ref(), options)
    }

    fn put_on(
        &self,
        io: &mut impl ClientIo,
        key: &[u8],
        value: &[u8],
        options: PutOptions,
    ) -> Result<u64, Error> {
        check_key(key)?;
        let mut headers = vec![
            (EXPECT.to_owned(), options.expect.encode()),
            (
                DURABLE.to_owned(),
                if options.durable { "1" } else { "0" }.into(),
            ),
        ];
        if let Some(ttl) = options.ttl_ms {
            headers.push((TTL.to_owned(), ttl.to_string()));
        }
        let path = format!("{PREFIX}/k/{}", wire::hex(key));
        self.invalidate(key);
        let now = io.now_ms();
        let response = io
            .call(&self.address(key), "PUT", path, headers, value.to_vec())
            .map_err(Error::Call)?;
        let version = written(response.status, &response.body, false, false)?;
        // Only the shard knows when the TTL started. The next get
        // fills the cache with the expiry it reports.
        if options.ttl_ms.is_none() {
            self.remember(
                key,
                now,
                Some(Entry {
                    value: value.to_vec(),
                    version,
                    expires_at: None,
                }),
            );
        }
        Ok(version)
    }

    /// Removes `key`; `true` if it was there.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<bool, Error> {
        self.delete_on(&mut HostIo, key.as_ref(), Expect::Any)
    }

    /// Removes `key` only if it holds `version`; [`Error::Conflict`]
    /// otherwise.
    pub fn delete_if(&self, key: impl AsRef<[u8]>, version: u64) -> Result<bool, Error> {
        self.delete_on(&mut HostIo, key.as_ref(), Expect::Version(version))
    }

    fn delete_on(&self, io: &mut impl ClientIo, key: &[u8], expect: Expect) -> Result<bool, Error> {
        check_key(key)?;
        let path = format!("{PREFIX}/k/{}", wire::hex(key));
        let headers = vec![(EXPECT.to_owned(), expect.encode())];
        self.invalidate(key);
        let now = io.now_ms();
        let response = io
            .call(&self.address(key), "DELETE", path, headers, Vec::new())
            .map_err(Error::Call)?;
        let removed = written(response.status, &response.body, true, false)? == 1;
        self.remember(key, now, None);
        Ok(removed)
    }

    /// Up to `limit` keys starting with `prefix`, in byte order, after
    /// `after` (exclusive) if given: pass the last key of a page to get the
    /// next one. Asks every shard (one call each), so it costs more than a
    /// read; keep it for listings, not hot paths.
    pub fn list(
        &self,
        prefix: impl AsRef<[u8]>,
        after: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, Error> {
        let prefix = prefix.as_ref();
        let mut path = format!("{PREFIX}/list?prefix={}&limit={limit}", wire::hex(prefix));
        if let Some(after) = after {
            path.push_str("&after=");
            path.push_str(&wire::hex(after));
        }
        let mut pages = Vec::new();
        for index in 0..self.shards {
            let address = format!("{}/{}", self.class, shard_name(index));
            let response = wire::call_known(&address, "GET", path.clone(), Vec::new(), Vec::new())
                .map_err(Error::Call)?;
            if response.status != 200 {
                return Err(refused(response.status, &response.body));
            }
            pages.push(decode_keys(&response.body).ok_or_else(bad_reply)?);
        }
        Ok(merge_pages(pages, limit))
    }
}

impl Client {
    /// Keys spread over the shards of a map (ADR 0049) instead of a fixed
    /// count: `map`'s shards are actors of `class` (deploy
    /// [`MappedShard`]), and its ranges are published in a directory
    /// actor. The default route asks the directory before every request;
    /// a front uses [`Route::Shape`].
    pub fn on_map(class: &str, map: &str) -> MapClient {
        MapClient {
            names: Names::new(class, map),
            route: Route::Directory,
            snapshot: RefCell::new(None),
            retry_for_ms: crate::shard::RETRY_FOR_MS,
            answered: RefCell::new(None),
        }
    }
}

/// The key-value client over a map ([`Client::on_map`]): the same calls,
/// options and errors as [`Client`], plus [`Error::Closed`] when a key's
/// range stayed refused for the whole retry time. A request refused by a
/// shard (`moved`, `closed`) was not applied and is retried on the right
/// shard; a failed call is not retried.
#[derive(Debug, Clone)]
pub struct MapClient {
    names: Names,
    route: Route,
    snapshot: RefCell<Option<Map>>,
    retry_for_ms: u64,
    answered: RefCell<Option<Answered>>,
}

/// Which shard answered a [`MapClient`]'s last key request, and under which
/// map version ([`MapClient::last_answered`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answered {
    /// The shard that served the request (`class/name`): the one the client
    /// called last.
    pub shard: String,
    /// The map version of the range that served it, as the shard's own
    /// rows hold it ([`VERSION_HEADER`](crate::shard::VERSION_HEADER));
    /// `None` from a shard before 0.16.1.
    pub version: Option<u64>,
}

impl MapClient {
    /// How the client finds a key's shard. A [`Route::Snapshot`]'s copy is
    /// replaced by the directory's map on a miss.
    pub fn route(mut self, route: Route) -> Self {
        if let Route::Snapshot(map) = &route {
            *self.snapshot.get_mut() = Some(map.clone());
        }
        self.route = route;
        self
    }

    /// The class of the map's directory actor (default `directory`).
    pub fn directory_class(mut self, class: &str) -> Self {
        self.names = self.names.with_directory_class(class);
        self
    }

    /// How long refusals are waited out before [`Error::Closed`] (default
    /// 10 s).
    pub fn retry_for(mut self, ms: u64) -> Self {
        self.retry_for_ms = ms;
        self
    }

    fn send<T>(
        &self,
        key: &[u8],
        method: &str,
        headers: Vec<(String, String)>,
        body: &[u8],
        served: impl Fn(u16, &[u8]) -> Result<T, Error>,
    ) -> Result<T, Error> {
        check_key(key)?;
        let path = format!("{}kv/k/{}", crate::shard::PREFIX, wire::hex(key));
        // This client reads the hint of a `409 moved` (ADR 0049).
        let mut headers = headers;
        headers.push((crate::shard::HINT_HEADER.to_owned(), "1".to_owned()));
        let mut io = Live(directory::Client::new(self.names.directory()));
        let mut snapshot = self.snapshot.borrow_mut();
        *self.answered.borrow_mut() = None;
        routed(
            &self.names,
            &self.route,
            &mut snapshot,
            directory::point(key),
            self.retry_for_ms,
            &mut io,
            |target| {
                let r =
                    wire::call_known(target, method, path.clone(), headers.clone(), body.to_vec())
                        .map_err(Error::Call)?;
                if let Some((answer, hint)) = parse_refusal(r.status, &r.body) {
                    return Ok(Reply::Refused(answer, hint));
                }
                *self.answered.borrow_mut() = Some(Answered {
                    shard: target.to_owned(),
                    version: wire::header(&r.headers, crate::shard::VERSION_HEADER)
                        .and_then(|v| v.parse().ok()),
                });
                served(r.status, &r.body).map(Reply::Served)
            },
        )
        .map_err(|f| match f {
            Failure::Attempt(e) => e,
            Failure::Shard(e) => from_shard(e),
        })
    }

    /// Which shard answered the last key request (`get`, a write or a
    /// delete), and under which map version: `None` if it got no shard's
    /// answer (a refusal for the whole retry time, a failed call). Set on a
    /// conflict too, which is that shard's answer. For a log that checks
    /// that no two shards answered one key under one version.
    pub fn last_answered(&self) -> Option<Answered> {
        self.answered.borrow().clone()
    }

    /// The entry at `key`.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Entry>, Error> {
        self.send(key.as_ref(), "GET", Vec::new(), &[], mapped_get)
    }

    /// Stores `value` at `key` (durably); returns the new version.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.put_with(key, value, PutOptions::default())
    }

    /// Stores `value` only if `key` is at `expected` (`None`: absent).
    pub fn compare_and_set(
        &self,
        key: impl AsRef<[u8]>,
        expected: Option<u64>,
        value: impl AsRef<[u8]>,
    ) -> Result<u64, Error> {
        let expect = expected.map_or(Expect::Absent, Expect::Version);
        self.put_with(
            key,
            value,
            PutOptions {
                expect,
                ..PutOptions::default()
            },
        )
    }

    /// Stores `value` at `key` with `options`; returns the new version.
    pub fn put_with(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        options: PutOptions,
    ) -> Result<u64, Error> {
        let mut headers = vec![
            (EXPECT.to_owned(), options.expect.encode()),
            (
                DURABLE.to_owned(),
                if options.durable { "1" } else { "0" }.into(),
            ),
        ];
        if let Some(ttl) = options.ttl_ms {
            headers.push((TTL.to_owned(), ttl.to_string()));
        }
        self.send(key.as_ref(), "PUT", headers, value.as_ref(), mapped_put)
    }

    /// Removes `key`; `true` if it was there.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<bool, Error> {
        self.delete_with(key.as_ref(), Expect::Any)
    }

    /// Removes `key` only if it holds `version`.
    pub fn delete_if(&self, key: impl AsRef<[u8]>, version: u64) -> Result<bool, Error> {
        self.delete_with(key.as_ref(), Expect::Version(version))
    }

    fn delete_with(&self, key: &[u8], expect: Expect) -> Result<bool, Error> {
        let headers = vec![(EXPECT.to_owned(), expect.encode())];
        self.send(key, "DELETE", headers, &[], mapped_delete)
    }

    /// Up to `limit` keys starting with `prefix`, in byte order, after
    /// `after`. Asks every shard the map names (16 calls at a time); each
    /// answers with the ranges it served from, and a listing is accepted only
    /// if those cover every point once. Otherwise (a change was under way)
    /// it waits and asks again, up to the retry time. Not one moment across
    /// shards.
    pub fn list(
        &self,
        prefix: impl AsRef<[u8]>,
        after: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, Error> {
        self.names.validate().map_err(from_shard)?;
        let mut path = format!(
            "{}kv/list?prefix={}&limit={limit}",
            crate::shard::PREFIX,
            wire::hex(prefix.as_ref())
        );
        if let Some(after) = after {
            path.push_str("&after=");
            path.push_str(&wire::hex(after));
        }
        let mut io = Live(directory::Client::new(self.names.directory()));
        let deadline = io.now_ms().saturating_add(self.retry_for_ms);
        let mut wait = 50;
        loop {
            let map = io
                .entries()
                .map_err(|e| Error::Call(format!("directory: {e}")))?;
            let mut targets: Vec<String> = Vec::new();
            for e in &map.entries {
                if self.names.shard_number(&e.target).is_none() {
                    return Err(Error::Call(format!("the map names {}", e.target)));
                }
                if !targets.contains(&e.target) {
                    targets.push(e.target.clone());
                }
            }
            let mut served = Vec::new();
            let mut pages = Vec::new();
            let mut complete = true;
            for chunk in targets.chunks(16) {
                let calls: Vec<_> = chunk
                    .iter()
                    .map(|t| {
                        (
                            t.clone(),
                            crate::actors::Request {
                                method: "GET".into(),
                                path: path.clone(),
                                headers: Vec::new(),
                                body: Vec::new(),
                            },
                        )
                    })
                    .collect();
                for (target, r) in chunk.iter().zip(crate::calls::call_many(&calls)) {
                    let r = r.map_err(|e| wire::call_failed(target, e));
                    let r = r
                        .and_then(|r| wire::known(target, r))
                        .map_err(|e| Error::Call(format!("listing a shard: {e}")))?;
                    if parse_refusal(r.status, &r.body).is_some() {
                        complete = false;
                        continue;
                    }
                    if r.status != 200 {
                        return Err(refused(r.status, &r.body));
                    }
                    let (ranges, keys) = decode_listing(&r.body).ok_or_else(bad_reply)?;
                    served.extend(ranges);
                    pages.push(keys);
                }
            }
            if complete && covers_once(&served) {
                return Ok(merge_pages(pages, limit));
            }
            let now = io.now_ms();
            if now >= deadline {
                return Err(Error::Closed);
            }
            io.sleep_ms(wait.min(deadline - now));
            wait = (wait * 2).min(800);
        }
    }
}

fn from_shard(e: crate::shard::Error) -> Error {
    match e {
        crate::shard::Error::Closed => Error::Closed,
        crate::shard::Error::Storage(m) => Error::Storage(m),
        e => Error::Call(e.to_string()),
    }
}

/// A shard's listing: the ranges it served from, then the keys.
pub(crate) fn encode_listing(ranges: &[(u64, Option<u64>)], keys: &[Vec<u8>]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(ranges.len() as u64);
    for (lo, hi) in ranges {
        w.u64(*lo).u64(u64::from(hi.is_some())).u64(hi.unwrap_or(0));
    }
    w.bytes(&encode_keys(keys));
    w.finish()
}

#[allow(clippy::type_complexity, reason = "a private wire shape")]
pub(crate) fn decode_listing(buf: &[u8]) -> Option<(Vec<(u64, Option<u64>)>, Vec<Vec<u8>>)> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    if n > crate::directory::MAX_ENTRIES as u64 {
        return None;
    }
    let mut ranges = Vec::new();
    for _ in 0..n {
        let lo = r.u64()?;
        let hi = match (r.u64()?, r.u64()?) {
            (0, 0) => None,
            (1, hi) if hi > lo => Some(hi),
            _ => return None,
        };
        ranges.push((lo, hi));
    }
    // The pattern's wire: bytes after the fields this version knows, in the
    // listing and in its nested keys, are ignored (ADR 0049, section 10).
    let keys = read_keys(&mut Reader::new(r.bytes()?))?;
    Some((ranges, keys))
}

fn check_key(key: &[u8]) -> Result<(), Error> {
    if key.len() > MAX_KEY_LEN {
        return Err(Error::KeyTooLong);
    }
    Ok(())
}

/// The TTL header of a write. Absent, the key does not expire; present, it
/// must be a whole number of milliseconds that fits in 64 bits, or the
/// write is answered `400` instead of being stored without expiry.
#[cfg(feature = "actor")]
pub(crate) fn ttl_header(headers: &[(String, String)]) -> Result<Option<u64>, (u16, Vec<u8>)> {
    match wire::header(headers, TTL) {
        None => Ok(None),
        Some(t) => t
            .parse()
            .map(Some)
            .map_err(|_| (400, b"bad ttl header\n".to_vec())),
    }
}

/// An expiry as the table stores it: past SQLite's integer range it is
/// kept at the largest one, still an expiry rather than none.
#[cfg(feature = "actor")]
fn stored_expiry(at: Option<u64>) -> Option<i64> {
    at.map(|t| i64::try_from(t).unwrap_or(i64::MAX))
}

fn bad_reply() -> Error {
    Error::Refused(200, "malformed reply from shard".into())
}

/// A mapped shard's answer to a get that is not a refusal: the entry, none
/// (`404`), or the request's error.
pub(crate) fn mapped_get(status: u16, body: &[u8]) -> Result<Option<Entry>, Error> {
    match status {
        200 => Ok(Some(
            read_entry(&mut Reader::new(body)).ok_or_else(bad_reply)?,
        )),
        404 => Ok(None),
        s => Err(refused(s, body)),
    }
}

// Mapped v1 permits trailing extension fields (ADR 0049).
fn written(status: u16, body: &[u8], delete: bool, mapped: bool) -> Result<u64, Error> {
    match status {
        200 => Reader::new(body)
            .u64()
            .filter(|&n| (mapped || body.len() == 8) && if delete { n <= 1 } else { n != 0 })
            .ok_or_else(|| Error::Call(bad_reply().to_string())),
        409 => Err(Error::Conflict),
        s if wire::rejected(s) => Err(refused(s, body)),
        s => Err(Error::Call(refused(s, body).to_string())),
    }
}

pub(crate) fn mapped_put(status: u16, body: &[u8]) -> Result<u64, Error> {
    written(status, body, false, true)
}

pub(crate) fn mapped_delete(status: u16, body: &[u8]) -> Result<bool, Error> {
    written(status, body, true, true).map(|n| n == 1)
}

fn refused(status: u16, body: &[u8]) -> Error {
    Error::Refused(status, String::from_utf8_lossy(body).trim().to_owned())
}

/// Merges sorted pages from every shard into one sorted page of `limit`.
fn merge_pages(pages: Vec<Vec<Vec<u8>>>, limit: u32) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> = pages.into_iter().flatten().collect();
    keys.sort();
    keys.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    keys
}

pub(crate) fn encode_entry(entry: &Entry) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(entry.version)
        .u64(entry.expires_at.unwrap_or(0))
        .bytes(&entry.value);
    w.finish()
}

pub(crate) fn decode_entry(buf: &[u8]) -> Option<Entry> {
    let mut r = Reader::new(buf);
    let entry = read_entry(&mut r)?;
    r.is_empty().then_some(entry)
}

/// An entry's fields. The fixed-count store's reply has nothing after them
/// ([`decode_entry`]); a mapped shard's may (ADR 0049, section 10).
pub(crate) fn read_entry(r: &mut Reader<'_>) -> Option<Entry> {
    let version = r.u64()?;
    let expires_at = Some(r.u64()?).filter(|t| *t != 0);
    let value = r.bytes()?.to_vec();
    Some(Entry {
        value,
        version,
        expires_at,
    })
}

fn encode_keys(keys: &[Vec<u8>]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(keys.len() as u64);
    for k in keys {
        w.bytes(k);
    }
    w.finish()
}

fn decode_keys(buf: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut r = Reader::new(buf);
    let keys = read_keys(&mut r)?;
    r.is_empty().then_some(keys)
}

fn read_keys(r: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    let n = r.u64()?;
    let mut keys = Vec::new();
    for _ in 0..n {
        keys.push(r.bytes()?.to_vec());
    }
    Some(keys)
}

/// The most entries an instance's read cache holds (cached absences
/// included).
pub const READ_CACHE_ENTRIES: usize = 4096;

/// The most bytes an instance's read cache holds: each entry counts its
/// cache key (the class, one byte, the key) plus its value. A value whose
/// entry alone is larger is not cached.
pub const READ_CACHE_BYTES: usize = 4 * 1024 * 1024;

thread_local! {
    static CACHE: RefCell<ReadCache> =
        RefCell::new(ReadCache::new(READ_CACHE_ENTRIES, READ_CACHE_BYTES));
}

/// A bounded map of recent reads: at most `capacity` entries and `budget`
/// bytes. When an insert would pass either bound, expired entries go first,
/// then everything: simple, and a full cache is refilled by the next reads.
#[derive(Debug)]
struct ReadCache {
    entries: HashMap<Vec<u8>, (u64, Option<Entry>)>,
    capacity: usize,
    budget: usize,
    bytes: usize,
}

/// The bytes one cached entry counts against the budget.
fn cost(key: &[u8], entry: Option<&Entry>) -> usize {
    key.len().saturating_add(entry.map_or(0, |e| e.value.len()))
}

impl ReadCache {
    fn new(capacity: usize, budget: usize) -> Self {
        Self {
            entries: HashMap::new(),
            capacity,
            budget,
            bytes: 0,
        }
    }

    /// `Some(entry)` if read less than `max_age` ago (and not expired since).
    #[allow(clippy::option_option, reason = "a miss differs from a cached absence")]
    fn get(&self, key: &[u8], now: u64, max_age: u64) -> Option<Option<Entry>> {
        let (at, entry) = self.entries.get(key)?;
        if now.saturating_sub(*at) >= max_age {
            return None;
        }
        match entry {
            Some(e) if e.expires_at.is_some_and(|t| t <= now) => Some(None),
            other => Some(other.clone()),
        }
    }

    /// Keeps `entry` (`None`: absent) as read at `now`. An entry larger than
    /// the whole budget is not kept, and the key's older entry is dropped.
    fn insert(&mut self, key: Vec<u8>, now: u64, entry: Option<Entry>) {
        self.remove(&key);
        let size = cost(&key, entry.as_ref());
        if size > self.budget {
            return;
        }
        let full = |c: &Self| c.entries.len() >= c.capacity || c.bytes + size > c.budget;
        if full(self) {
            self.entries.retain(|_, (_, e)| {
                e.as_ref()
                    .is_none_or(|e| e.expires_at.is_none_or(|t| t > now))
            });
            self.bytes = self
                .entries
                .iter()
                .map(|(k, (_, e))| cost(k, e.as_ref()))
                .sum();
            if full(self) {
                self.entries.clear();
                self.bytes = 0;
            }
        }
        self.bytes += size;
        self.entries.insert(key, (now, entry));
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some((_, e)) = self.entries.remove(key) {
            self.bytes -= cost(key, e.as_ref());
        }
    }
}

/// A ready-made shard class: `wasmkeep_sdk::export!(Shard)`. It answers
/// only other actors (an outside client gets `403`), and uses the actor's
/// alarm to delete expired keys.
#[derive(Debug)]
#[cfg(feature = "actor")]
pub struct Shard;

#[cfg(feature = "actor")]
impl crate::Actor for Shard {
    fn on_init() -> Result<(), String> {
        shard::init().map_err(|e| e.to_string())
    }

    fn on_alarm() -> Result<(), String> {
        shard::on_alarm().map_err(|e| e.to_string())
    }
}

#[cfg(feature = "actor")]
impl http::Guest for Shard {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        shard::handle(request, out);
    }
}

/// The shard side: the table, the operations on it and the protocol
/// [`Client`] speaks. For a shard class with code of its own; otherwise
/// export [`Shard`].
#[cfg(feature = "actor")]
pub mod shard {
    #[cfg(test)]
    use super::test_store::{self as storage, self as alarms, now_ms, own};
    use super::*;
    #[cfg(not(test))]
    use crate::{alarms, life::own, storage};

    /// How many expired keys one alarm deletes; more are left to the next.
    const PURGE_BATCH: u32 = 500;

    /// The store's tables, in the form `wasmkeep_schema` names.
    pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "kv",
        version: 1,
        tables: &[
            crate::schema::Table {
                name: "wasmkeep_kv",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_kv (
                key BLOB PRIMARY KEY,
                value BLOB NOT NULL,
                version INTEGER NOT NULL,
                expires_at INTEGER
            ) WITHOUT ROWID",
                columns: &[
                    ("key", "BLOB"),
                    ("value", "BLOB"),
                    ("version", "INTEGER"),
                    ("expires_at", "INTEGER"),
                ],
            },
            crate::schema::Table {
                name: "wasmkeep_kv_meta",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_kv_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                seq INTEGER NOT NULL
            )",
                columns: &[("id", "INTEGER"), ("seq", "INTEGER")],
            },
        ],
    };

    /// Creates the tables (idempotent). Call from `on_init`. Fails when
    /// they are in a form this SDK does not read (`wasmkeep_schema`).
    pub fn init() -> Result<(), SqlError> {
        crate::schema::ensure_sql(&PATTERN)?;
        storage::exec(PATTERN.tables[0].ddl, &[])?;
        storage::exec(
            "CREATE INDEX IF NOT EXISTS wasmkeep_kv_expiry ON wasmkeep_kv (expires_at)
             WHERE expires_at IS NOT NULL",
            &[],
        )?;
        storage::exec(PATTERN.tables[1].ddl, &[])?;
        storage::exec(
            "INSERT OR IGNORE INTO wasmkeep_kv_meta (id, seq) VALUES (1, 0)",
            &[],
        )?;
        crate::life::init(&mut crate::schema::Host).map_err(internal)?;
        Ok(())
    }
    fn internal(message: String) -> SqlError {
        SqlError {
            kind: crate::SqlErrorKind::Internal,
            message,
        }
    }
    /// Before a version is given: a store that was put back goes on from the clock.
    fn counts_on() -> Result<(), Error> {
        let raise = |db: &mut crate::schema::Host, version| {
            let q = "UPDATE wasmkeep_kv_meta SET seq = max(seq, ?1) WHERE id = 1";
            crate::schema::Sql::exec(db, q, &params![version])
        };
        let (db, own) = (&mut crate::schema::Host, own());
        crate::life::counts_on(db, "kv", own.as_deref(), now_ms(), raise).map_err(Error::Storage)
    }

    /// The tables of one layout: the fixed-count shard's, or a mapped
    /// shard's (whose rows also carry their point).
    #[derive(Debug, Clone, Copy)]
    pub(super) struct Table {
        kv: &'static str,
        meta: &'static str,
        mapped: bool,
    }
    const FIXED: Table = Table {
        kv: "wasmkeep_kv",
        meta: "wasmkeep_kv_meta",
        mapped: false,
    };
    /// An SQL condition on `point` for rows inside `ranges` (none: false),
    /// its parameters numbered from `first`.
    pub(crate) fn in_ranges(ranges: &[(u64, Option<u64>)], first: usize) -> (String, Vec<Value>) {
        let mut parts = Vec::new();
        let mut params = Vec::new();
        for (lo, hi) in ranges {
            let n = first + params.len();
            params.push(Value::from(lo.to_be_bytes().to_vec()));
            match hi {
                Some(hi) => {
                    parts.push(format!("(point >= ?{n} AND point < ?{})", n + 1));
                    params.push(Value::from(hi.to_be_bytes().to_vec()));
                }
                None => parts.push(format!("(point >= ?{n})")),
            }
        }
        if parts.is_empty() {
            ("0".into(), params)
        } else {
            (format!("({})", parts.join(" OR ")), params)
        }
    }

    fn now() -> i64 {
        i64::try_from(now_ms()).unwrap_or(i64::MAX)
    }

    fn as_u64(v: Option<&Value>) -> Option<u64> {
        v.and_then(Value::as_i64)
            .and_then(|v| u64::try_from(v).ok())
    }

    /// The live entry at `key` (an expired one reads as absent).
    pub fn get(key: &[u8]) -> Result<Option<Entry>, Error> {
        get_in(FIXED, key)
    }

    pub(super) fn get_in(t: Table, key: &[u8]) -> Result<Option<Entry>, Error> {
        let rows = storage::query(
            &format!(
                "SELECT CASE WHEN length(value) > {MAX_VALUE} THEN substr(value, 1, {MAX_VALUE})
                        ELSE value END AS value, length(value) AS size,
                        version, expires_at FROM {}
                 WHERE key = ?1 AND (expires_at IS NULL OR expires_at > ?2)",
                t.kv
            ),
            &params![key, now()],
        )?;
        if rows.is_empty() {
            return Ok(None);
        }
        let mut value = rows
            .get(0, "value")
            .and_then(Value::as_bytes)
            .ok_or_else(|| Error::Storage("missing value".into()))?
            .to_vec();
        // A row written before the size limit can need a second result.
        // No other event runs between the two queries. Test expiry once.
        let size = as_u64(rows.get(0, "size")).unwrap_or(0);
        if size > MAX_VALUE as u64 {
            let rest = storage::query(
                &format!(
                    "SELECT substr(value, {MAX_VALUE} + 1) AS tail FROM {} WHERE key = ?1",
                    t.kv
                ),
                &params![key],
            )?;
            value.extend_from_slice(
                rest.get(0, "tail")
                    .and_then(Value::as_bytes)
                    .ok_or_else(|| Error::Storage("missing value tail".into()))?,
            );
        }
        if value.len() as u64 != size {
            return Err(Error::Storage("incomplete value".into()));
        }
        let version = as_u64(rows.get(0, "version")).unwrap_or(0);
        let expires_at = as_u64(rows.get(0, "expires_at"));
        Ok(Some(Entry {
            value,
            version,
            expires_at,
        }))
    }

    fn live_version(t: Table, key: &[u8]) -> Result<Option<u64>, Error> {
        let rows = storage::query(
            &format!(
                "SELECT version FROM {} WHERE key = ?1 AND (expires_at IS NULL OR expires_at > ?2)",
                t.kv
            ),
            &params![key, now()],
        )?;
        Ok(as_u64(rows.get(0, "version")))
    }

    /// Runs one write, durably if asked. Each operation ends in exactly one
    /// such write, so it needs no explicit transaction: the shard runs one
    /// event at a time, so nothing interleaves, and `exec-durable` also
    /// covers every write committed before it.
    fn write(durable: bool, sql: &str, params: &[Value]) -> Result<u64, Error> {
        Ok(if durable {
            storage::exec_durable(sql, params)?
        } else {
            storage::exec(sql, params)?
        })
    }

    /// A new version: one more than any this shard has handed out. Committed
    /// before the write that uses it, so a write that then fails only skips
    /// a number.
    fn next_version(t: Table) -> Result<u64, Error> {
        if !t.mapped {
            counts_on()?;
        }
        storage::exec(
            &format!("UPDATE {} SET seq = seq + 1 WHERE id = 1", t.meta),
            &[],
        )?;
        let rows = storage::query(&format!("SELECT seq FROM {} WHERE id = 1", t.meta), &[])?;
        as_u64(rows.get(0, "seq")).ok_or_else(|| Error::Storage("no version counter".into()))
    }

    /// Writes `value` at `key` if `options.expect` holds; returns the new
    /// version.
    pub fn put(key: &[u8], value: &[u8], options: PutOptions) -> Result<u64, Error> {
        put_in(FIXED, key, value, options)
    }

    pub(super) fn put_in(
        t: Table,
        key: &[u8],
        value: &[u8],
        options: PutOptions,
    ) -> Result<u64, Error> {
        check_key(key)?;
        if value.len() > MAX_VALUE {
            return Err(Error::Refused(413, "value too large".into()));
        }
        let now = now_ms();
        let expires_at = options.ttl_ms.map(|t| now.saturating_add(t));
        let current = live_version(t, key)?;
        if !options.expect.allows(current) {
            return Err(Error::Conflict);
        }
        let version = next_version(t)?;
        let expires = stored_expiry(expires_at);
        let version_i = i64::try_from(version).unwrap_or(i64::MAX);
        if t.mapped {
            let point = crate::directory::point(key).to_be_bytes().to_vec();
            write(
                options.durable,
                &format!(
                    "INSERT INTO {} (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT (key) DO UPDATE SET
                        value = excluded.value, version = excluded.version,
                        expires_at = excluded.expires_at",
                    t.kv
                ),
                &params![key, point, value, version_i, expires],
            )?;
        } else {
            write(
                options.durable,
                &format!(
                    "INSERT INTO {} (key, value, version, expires_at) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (key) DO UPDATE SET
                        value = excluded.value, version = excluded.version,
                        expires_at = excluded.expires_at",
                    t.kv
                ),
                &params![key, value, version_i, expires],
            )?;
        }
        if let Some(at) = expires_at {
            // The alarm deletes it; an earlier pending alarm already covers it.
            if alarms::get_alarm().is_none_or(|pending| pending > at) {
                alarms::set_alarm(at);
            }
        }
        Ok(version)
    }

    /// Removes `key` if `expect` holds; `true` if a live entry was removed.
    pub fn delete(key: &[u8], expect: Expect, durable: bool) -> Result<bool, Error> {
        delete_in(FIXED, key, expect, durable)
    }

    pub(super) fn delete_in(
        t: Table,
        key: &[u8],
        expect: Expect,
        durable: bool,
    ) -> Result<bool, Error> {
        check_key(key)?;
        let current = live_version(t, key)?;
        if !expect.allows(current) {
            return Err(Error::Conflict);
        }
        write(
            durable,
            &format!("DELETE FROM {} WHERE key = ?1", t.kv),
            &params![key],
        )?;
        Ok(current.is_some())
    }

    /// Up to `limit` live keys starting with `prefix`, after `after`.
    pub fn list(prefix: &[u8], after: Option<&[u8]>, limit: u32) -> Result<Vec<Vec<u8>>, Error> {
        list_in(FIXED, prefix, after, limit, None)
    }

    /// `ranges`: on a mapped shard, only rows whose point lies in one of
    /// them are listed.
    pub(super) fn list_in(
        t: Table,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
        ranges: Option<&[(u64, Option<u64>)]>,
    ) -> Result<Vec<Vec<u8>>, Error> {
        let len = i64::try_from(prefix.len()).unwrap_or(i64::MAX);
        let mut params = params![
            prefix,
            len,
            after.map(<[u8]>::to_vec),
            now(),
            i64::from(limit)
        ];
        let filter = match ranges {
            Some(ranges) => {
                let (sql, more) = in_ranges(ranges, 6);
                params.extend(more);
                format!("AND {sql}")
            }
            None => String::new(),
        };
        let rows = storage::query(
            &format!(
                "SELECT key FROM {}
                 WHERE key >= ?1 AND substr(key, 1, ?2) = ?1
                   AND (?3 IS NULL OR key > ?3)
                   AND (expires_at IS NULL OR expires_at > ?4)
                   {filter}
                 ORDER BY key LIMIT ?5",
                t.kv
            ),
            &params,
        )?;
        Ok((0..rows.len())
            .filter_map(|i| {
                rows.get(i, "key")
                    .and_then(Value::as_bytes)
                    .map(<[u8]>::to_vec)
            })
            .collect())
    }

    /// Deletes expired keys (up to a batch) and sets the alarm for the next
    /// expiry. The [`Shard`] class runs it as its alarm.
    pub fn on_alarm() -> Result<(), Error> {
        purge_in(FIXED, None)
    }

    /// Deletes expired rows (up to a batch), on a mapped shard only those in
    /// `ranges`, and sets the alarm for the next such expiry.
    pub(super) fn purge_in(t: Table, ranges: Option<&[(u64, Option<u64>)]>) -> Result<(), Error> {
        let (filter, more) = match ranges {
            Some(ranges) => {
                let (sql, more) = in_ranges(ranges, 3);
                (format!("AND {sql}"), more)
            }
            None => (String::new(), Vec::new()),
        };
        let mut params = params![now(), i64::from(PURGE_BATCH)];
        params.extend(more.iter().cloned());
        storage::exec(
            &format!(
                "DELETE FROM {kv} WHERE key IN (
                    SELECT key FROM {kv} WHERE expires_at IS NOT NULL AND expires_at <= ?1 {filter}
                    ORDER BY expires_at LIMIT ?2)",
                kv = t.kv
            ),
            &params,
        )?;
        // The same filter, its parameters renumbered from 1.
        let (filter, more) = match ranges {
            Some(ranges) => {
                let (sql, more) = in_ranges(ranges, 1);
                (format!("AND {sql}"), more)
            }
            None => (String::new(), Vec::new()),
        };
        let rows = storage::query(
            &format!(
                "SELECT MIN(expires_at) AS next FROM {} WHERE expires_at IS NOT NULL {filter}",
                t.kv
            ),
            &more,
        )?;
        match as_u64(rows.get(0, "next")) {
            Some(next) => alarms::set_alarm(next),
            None => alarms::clear_alarm(),
        }
        Ok(())
    }

    /// Serves [`Client`]'s protocol. Requests from outside clients (without
    /// `x-wasmkeep-caller`) get `403`: only other actors may use the shard.
    pub fn handle(request: IncomingRequest, out: ResponseOutparam) {
        handle_allowing(request, out, |_| true);
    }

    /// Like [`handle`], also refusing (`403`) actors for which `allow`
    /// returns `false`; it gets the caller's `tenant/class/name`.
    pub fn handle_allowing(
        request: IncomingRequest,
        out: ResponseOutparam,
        allow: impl Fn(&str) -> bool,
    ) {
        let (status, body) = answer(&wire::Asked::of(&request), allow);
        let content_type = if status == 200 {
            "application/octet-stream"
        } else {
            "text/plain"
        };
        http::respond(out, status, content_type, &body);
    }

    /// What [`handle_allowing`] answers.
    pub(crate) fn answer(asked: &wire::Asked, allow: impl Fn(&str) -> bool) -> (u16, Vec<u8>) {
        match &asked.caller {
            Some(caller) if allow(caller) => serve(asked),
            _ => (403, b"only other actors may use this shard\n".to_vec()),
        }
    }

    // Only old rows can exceed the framed response limit. Split metadata
    // from data, so no client ever splices bytes from different versions.
    pub(super) fn get_reply(key: &[u8], expect: Expect) -> Result<(u16, Vec<u8>), Error> {
        let Some(mut e) = get(key)? else {
            return Ok((404, b"no such key\n".to_vec()));
        };
        if let Expect::Version(version) = expect {
            if version != e.version || e.value.len() <= MAX_FRAMED_VALUE {
                return Err(Error::Conflict);
            }
            return Ok((206, e.value));
        }
        if e.value.len() > MAX_FRAMED_VALUE {
            e.value = (e.value.len() as u64).to_be_bytes().to_vec();
            return Ok((206, encode_entry(&e)));
        }
        Ok((200, encode_entry(&e)))
    }

    fn serve(asked: &wire::Asked) -> (u16, Vec<u8>) {
        let path = asked.path.as_str();
        let method = &asked.method;
        let Some(rest) = path.strip_prefix(PREFIX) else {
            return wire::no_route("key-value store", &http::method_name(method), path);
        };
        let headers = &asked.headers;
        let result = if let Some(hex) = rest.strip_prefix("/k/") {
            let Some(key) = wire::unhex(hex.split('?').next().unwrap_or_default()) else {
                return (400, b"key is not hex\n".to_vec());
            };
            let expect = match wire::header(headers, EXPECT).map(Expect::decode) {
                None => Expect::Any,
                Some(Some(e)) => e,
                Some(None) => return (400, b"bad expect header\n".to_vec()),
            };
            let durable = wire::header(headers, DURABLE) != Some("0");
            match method {
                Method::Get => get_reply(&key, expect),
                Method::Put => {
                    let Some(value) = asked.body(MAX_VALUE) else {
                        return (413, b"value too large\n".to_vec());
                    };
                    let ttl_ms = match ttl_header(headers) {
                        Ok(ttl) => ttl,
                        Err(reply) => return reply,
                    };
                    let options = PutOptions {
                        expect,
                        ttl_ms,
                        durable,
                    };
                    put(&key, &value, options).map(|v| {
                        let mut w = Writer::default();
                        w.u64(v);
                        (200, w.finish())
                    })
                }
                Method::Delete => delete(&key, expect, durable).map(|removed| {
                    let mut w = Writer::default();
                    w.u64(u64::from(removed));
                    (200, w.finish())
                }),
                _ => Ok((405, b"use GET, PUT or DELETE\n".to_vec())),
            }
        } else if rest.split('?').next() == Some("/list") && matches!(method, Method::Get) {
            let prefix = wire::query_param(rest, "prefix").map_or(Some(Vec::new()), wire::unhex);
            let after = wire::query_param(rest, "after").map(wire::unhex);
            let limit = wire::query_param(rest, "limit")
                .and_then(|l| l.parse().ok())
                .unwrap_or(1000_u32);
            match (prefix, after) {
                (Some(prefix), None) => list(&prefix, None, limit),
                (Some(prefix), Some(Some(after))) => list(&prefix, Some(&after), limit),
                _ => return (400, b"prefix or after is not hex\n".to_vec()),
            }
            .map(|keys| (200, encode_keys(&keys)))
        } else {
            return wire::no_route("key-value store", &http::method_name(method), path);
        };
        match result {
            Ok(r) => r,
            Err(Error::Conflict) => (409, b"conflict\n".to_vec()),
            Err(Error::KeyTooLong) => (400, b"key too long\n".to_vec()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        }
    }
}

#[cfg(feature = "actor")]
#[path = "kv/mapped.rs"]
mod on_map;
/// The mapped store's tables' form, for the schema module's tests.
#[cfg(test)]
pub(crate) use on_map::mapped::PATTERN as MAPPED_PATTERN;
#[cfg(feature = "actor")]
pub use on_map::{KvStore, MAX_MAPPED_VALUE, MappedShard, mapped};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod wire_tests;

#[cfg(test)]
pub(crate) mod test_store;
