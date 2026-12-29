//! An app's durable ownership-format setting ([ADR 0035], section 5):
//! `formats/<tenant>/<app>/recorded-head` under the bucket prefix, outside
//! both `state/` and `apps/`, so state replacement, app deletion,
//! `--recreate`, deploy restoration and component rollback never touch it.
//!
//! Absent: the app writes ownership records in version 1. The exact body
//! [`ENABLED_BODY`]: it has enabled the recorded-head format
//! (`wasmkeep-owner 2`), one way. Anything else refuses service.
//!
//! Servers and the CLI enforce it: an enabled app writes version 2
//! records; `wasmkeep app format --enable` writes the setting.
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md

/// The setting's body once enabled, exactly.
pub const ENABLED_BODY: &[u8] = b"wasmkeep-recorded-head 1\n";

/// The setting's key under the bucket prefix (`prefix` ends in `/` or is
/// empty).
pub fn key(prefix: &str, tenant: &str, app: &str) -> String {
    format!("{prefix}formats/{tenant}/{app}/recorded-head")
}

/// The setting's key for the app `root` names, under its bucket prefix:
/// what servers and the CLI both read.
pub fn key_of(root: &crate::state_root::StateRoot) -> String {
    key(root.prefix(), root.tenant(), root.app())
}

/// An app's ownership format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppFormat {
    /// No setting: version 1 records.
    Version1,
    /// Enabled: version 2 records, with the recorded head.
    RecordedHead,
}

/// The setting holds something this version cannot read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the app's ownership-format setting is unreadable ({len} bytes); refusing service")]
pub struct Unknown {
    /// Its length.
    pub len: usize,
}

/// The format a read of the setting gives (`None`: absent).
pub fn decode(body: Option<&[u8]>) -> Result<AppFormat, Unknown> {
    match body {
        None => Ok(AppFormat::Version1),
        Some(ENABLED_BODY) => Ok(AppFormat::RecordedHead),
        Some(other) => Err(Unknown { len: other.len() }),
    }
}

/// An app's upgrade floor ([ADR 0020], amendment on lease reads):
/// `formats/<tenant>/<app>/floor` under the bucket prefix, beside the
/// recorded-head setting. Its body is exactly `wasmkeep-floor 1\n` then
/// the lowest minor version allowed to serve the app, as
/// `<major>.<minor>\n` (`0.9`), in decimal without leading zeros.
///
/// Read by every node at start since 0.8.1, before its first lease write
/// and again right after it: a floor above the binary's own minor version
/// stops the start, a missing record starts as before, and
/// a body this version cannot read refuses to start (as an unreadable
/// format setting refuses service). Nothing writes it before 0.9.0. From
/// then on [`floor::raise`] is what raises it ([ADR 0043], section 3):
/// `wasmkeep cluster upgrade finalize` calls it once every live node runs
/// the new minor version, so a node of an older version that was offline
/// meanwhile cannot come back, and so does the first writer into an app
/// that holds nothing ([`crate::upgrade::born_finalized`]).
///
/// **One more line, `state-sealed\n`,** says that the app's state is, or is
/// about to be, encrypted in the bucket ([ADR 0051], section 9). [`floor::mark`]
/// writes it, before `state-keys/current` says so. Only [`floor::unmark`] takes it away
/// again, of an app of which nothing was encrypted yet. A
/// node whose credentials may not read `state-keys/` tells by it an app that was
/// never encrypted from one that it must not serve. A version that does not know
/// the line reads the record as unreadable and refuses the app. Its nodes and
/// writers never meet one, since no app is encrypted before its floor is above
/// every such version; its backups do, and end there.
///
/// **From a floor of [`floor::COUNTED`] that line carries a count,**
/// `state-sealed <n>\n`, and an app whose mark was taken off says
/// `state-unsealed <n>\n` ([ADR 0051], amendment of 2026-12-29). Every
/// [`floor::mark`] and [`floor::unmark`] writes the next count, so no body is
/// ever written twice: where the bucket's version of an object is a hash of
/// its body, a write that was conditional on an earlier body cannot land on a
/// later one that reads the same. Every version from [`floor::COUNTED`] reads
/// both forms at any floor; below that floor the two older bodies are written,
/// which is all that its nodes read.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
/// [ADR 0043]: ../../../docs/adr/0043-rolling-upgrades.md
/// [ADR 0051]: ../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md
pub mod floor {
    /// The record's first line.
    pub const HEADER: &str = "wasmkeep-floor 1";
    /// Its last line, of an app that was ever encrypted; from [`COUNTED`],
    /// followed by a space and a count.
    const SEALED: &str = "state-sealed";
    /// Its last line, of an app whose mark was taken off, before its count.
    const UNSEALED: &str = "state-unsealed";

    /// The first floor at which the last line carries a count: every node and
    /// writer of an app at this floor reads it.
    pub const COUNTED: Minor = Minor {
        major: 0,
        minor: 27,
    };

    /// What the record says.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Record {
        /// The lowest minor version allowed to serve the app.
        pub floor: Minor,
        /// The app's state is encrypted in the bucket, or a command was about
        /// to encrypt it: see [`mark`].
        pub sealed: bool,
        /// How many times [`mark`] and [`unmark`] wrote the record since its
        /// floor reached [`COUNTED`]. `0`: never, and the body is of the older
        /// form, without a number.
        pub count: u64,
    }

    impl Record {
        /// The record of an app at `floor` that was never encrypted.
        pub const fn plain(floor: Minor) -> Self {
            Self {
                floor,
                sealed: false,
                count: 0,
            }
        }

        /// This record once [`mark`] (`sealed`) or [`unmark`] wrote it.
        /// `Ok(None)`: nothing to write, which only the older form has, of
        /// which there are two bodies. A counted record is always written
        /// anew, under the next count: that is what refuses a write still on
        /// its way that was to replace this one.
        fn turned(self, sealed: bool) -> Result<Option<Self>, Spent> {
            if self.count == 0 && self.floor < COUNTED {
                return Ok((self.sealed != sealed).then_some(Self { sealed, ..self }));
            }
            let count = self.count.checked_add(1).ok_or(Spent)?;
            Ok(Some(Self {
                sealed,
                count,
                ..self
            }))
        }
    }

    /// The count is at its last number.
    struct Spent;

    /// A minor version, `major.minor`, ordered.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Minor {
        /// The major version.
        pub major: u32,
        /// The minor version.
        pub minor: u32,
    }

    impl std::fmt::Display for Minor {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}.{}", self.major, self.minor)
        }
    }

    impl Minor {
        /// The minor version of a semantic version (`0.8.1`, `0.9.0-rc.1`):
        /// its first two numbers.
        pub fn of_version(version: &str) -> Option<Self> {
            let mut parts = version.split(['.', '-', '+']);
            Some(Self {
                major: number(parts.next()?)?,
                minor: number(parts.next()?)?,
            })
        }

        /// The minor version a node's heartbeat names (ADR 0043, section
        /// 5): `<major>.<minor>.<patch>`, three decimal numbers, then
        /// nothing, or `+` or `-` and anything. Stricter than
        /// [`Self::of_version`], and equal to it on every line this one
        /// accepts.
        pub fn of_node_version(line: &str) -> Option<Self> {
            let core = line.split(['-', '+']).next()?;
            let mut parts = core.split('.');
            let found = Self {
                major: number(parts.next()?)?,
                minor: number(parts.next()?)?,
            };
            number(parts.next()?)?;
            parts.next().is_none().then_some(found)
        }

        /// The minor version before this one in the same major version, if
        /// any (`0.9` gives `0.8`; `1.0` gives none).
        pub fn previous(self) -> Option<Self> {
            Some(Self {
                major: self.major,
                minor: self.minor.checked_sub(1)?,
            })
        }

        /// The next minor version in the same major version.
        pub fn next(self) -> Self {
            Self {
                major: self.major,
                minor: self.minor.saturating_add(1),
            }
        }
    }

    /// What a missing record reads as: `0.8`, the last version without a
    /// floor.
    pub const ABSENT: Minor = Minor { major: 0, minor: 8 };

    /// The oldest floor this version takes an app over from (ADR 0043,
    /// section 5): an app below it that has actors in the bucket or
    /// registered nodes is not started, written to or restored over
    /// ([`crate::upgrade::too_old`]). Raised only by a release that removes a
    /// reader.
    pub const OLDEST: Minor = Minor {
        major: 0,
        minor: 19,
    };

    /// What to install to bring an older app to [`OLDEST`], for a message.
    pub const THROUGH: &str = "0.19 (0.19.1 or later)";

    /// The floor in force: the record's, or [`ABSENT`] without one.
    pub fn in_force(floor: Option<Minor>) -> Minor {
        floor.unwrap_or(ABSENT)
    }

    /// The record's key relative to the bucket prefix: what a
    /// [`crate::lease::Bucket`] that already carries the prefix is given.
    pub fn relative_key(tenant: &str, app: &str) -> String {
        key("", tenant, app)
    }

    /// What [`raise`] did.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Raised {
        /// There was no record: created at the floor asked.
        Created,
        /// Replaced the record, which named this lower floor.
        Replaced(Minor),
        /// The record already names this floor, at or above the one asked:
        /// left as it is.
        Kept(Minor),
    }

    /// Why [`raise`] wrote nothing.
    #[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
    pub enum RaiseError {
        /// The record holds something this version cannot read.
        #[error("the app's upgrade floor `{key}` is unreadable ({len} bytes); nothing written")]
        Unreadable {
            /// The record's key.
            key: String,
            /// Its length.
            len: usize,
        },
        /// The bucket did not answer, or other writers kept winning.
        #[error("writing the app's upgrade floor: {0}")]
        Bucket(String),
        /// The count of its last line is at its last number.
        #[error("the app's upgrade floor `{key}` was marked too many times; nothing written")]
        Spent {
            /// The record's key.
            key: String,
        },
    }

    /// Raises the floor at `key` to `to` (ADR 0043, section 3), and keeps
    /// whatever else the record says. By conditional writes only (create when
    /// absent, replace only the version read) and only upward: a record at or
    /// above `to` is kept, and nothing lowers or deletes one. A lost race is
    /// read again, and so is a write without an answer.
    ///
    /// # Errors
    /// The record is unreadable (fail closed), or the bucket did not
    /// answer.
    pub async fn raise<B: crate::lease::Bucket>(
        bucket: &B,
        key: &str,
        to: Minor,
    ) -> Result<Raised, RaiseError> {
        let raised = change(bucket, key, |found| {
            Ok(match found {
                Some(record) if record.floor >= to => None,
                Some(record) => Some(Record {
                    floor: to,
                    ..record
                }),
                None => Some(Record::plain(to)),
            })
        });
        Ok(match raised.await? {
            Changed::Kept(record) => Raised::Kept(record.map_or(ABSENT, |record| record.floor)),
            Changed::From(None) => Raised::Created,
            Changed::From(Some(record)) => Raised::Replaced(record.floor),
        })
    }

    /// Says in the record at `key` that the app's state is encrypted, for good,
    /// and leaves the floor as it is: called before anything else says so, so
    /// that no node takes the app for one that never was. `false`: there is no
    /// record, and nothing was written. Every caller has checked the app's floor
    /// by then, so that is an error to report, never a floor to guess. It writes
    /// as [`raise`] does.
    ///
    /// From a floor of [`COUNTED`] it writes every time, also over a record
    /// that says so already: an [`unmark`] that got no answer may still be on
    /// its way to that record, and lands on nothing else.
    ///
    /// # Errors
    /// Those of [`raise`]: whether it is written is then not known.
    pub async fn mark<B: crate::lease::Bucket>(bucket: &B, key: &str) -> Result<bool, RaiseError> {
        let marked = turn(bucket, key, true).await?;
        Ok(!matches!(marked, Changed::Kept(None)))
    }

    /// Takes the mark of [`mark`] off again, and leaves the floor as it is: only for an app
    /// of which nothing is encrypted, whose operator gives that up. It writes as [`raise`]
    /// does.
    ///
    /// # Errors
    /// Those of [`raise`]: whether it is written is then not known.
    pub async fn unmark<B: crate::lease::Bucket>(bucket: &B, key: &str) -> Result<(), RaiseError> {
        turn(bucket, key, false).await.map(|_| ())
    }

    /// [`mark`] (`sealed`) or [`unmark`]: nothing where there is no record.
    async fn turn<B: crate::lease::Bucket>(
        bucket: &B,
        key: &str,
        sealed: bool,
    ) -> Result<Changed, RaiseError> {
        let spent = |Spent| RaiseError::Spent {
            key: key.to_owned(),
        };
        let turned = |found: Option<Record>| match found {
            Some(record) => record.turned(sealed).map_err(spent),
            None => Ok(None),
        };
        change(bucket, key, turned).await
    }

    /// What [`change`] did.
    enum Changed {
        /// Nothing: the record as found.
        Kept(Option<Record>),
        /// Replaced this one.
        From(Option<Record>),
    }

    /// Replaces the record at `key` by what `next` makes of it (`None`: nothing
    /// to do), for every writer of a record that may be there. By conditional
    /// writes only: create when absent, replace only the version that `next` was
    /// given. So of two writers at once neither drops what the other wrote: the
    /// one that loses reads again. So does one whose write got no answer, since
    /// it may have landed: it is sent again only over what is there then. If
    /// nothing is left to do by then, or what it sent is there, it is told as
    /// done here, though another may have done it: a `finalize` that raised the
    /// floor waits before it lists the nodes again, and one that found it raised
    /// does not.
    async fn change<B: crate::lease::Bucket>(
        bucket: &B,
        key: &str,
        next: impl Fn(Option<Record>) -> Result<Option<Record>, RaiseError>,
    ) -> Result<Changed, RaiseError> {
        use crate::lease::BucketError;
        let failed = |e: BucketError| RaiseError::Bucket(e.to_string());
        // What the first write that got no answer was to replace.
        let mut unanswered = None;
        // What it was to be replaced by.
        let mut sent = None;
        let mut patience = 3;
        // Every lost race means another writer landed: a few are plenty.
        for _ in 0..8 {
            let read = bucket.get(key).await.map_err(failed)?;
            let body = read.as_ref().map(|(body, _)| body.as_slice());
            let found = decode_record(body).map_err(|e| RaiseError::Unreadable {
                key: key.to_owned(),
                len: e.len,
            })?;
            // A counted mark always has a next one: its own is not written twice.
            if let (Some(before), true) = (unanswered, found.is_some() && found == sent) {
                return Ok(Changed::From(before));
            }
            let Some(record) = next(found)? else {
                return Ok(unanswered.map_or(Changed::Kept(found), Changed::From));
            };
            let body = encode_record(record);
            let written = match &read {
                Some((_, version)) => bucket.replace(key, body, version).await,
                None => bucket.create(key, body).await,
            };
            match written {
                Ok(_) => return Ok(Changed::From(found)),
                Err(BucketError::Conflict) => {}
                Err(e) => {
                    patience -= 1;
                    if patience == 0 {
                        return Err(failed(e));
                    }
                    unanswered = unanswered.or(Some(found));
                    sent = Some(record);
                }
            }
        }
        Err(RaiseError::Bucket(
            "other writers changed it on every try".to_owned(),
        ))
    }

    /// A decimal number without leading zeros or a sign.
    fn number(s: &str) -> Option<u32> {
        let ok = !s.is_empty()
            && s.bytes().all(|b| b.is_ascii_digit())
            && (s == "0" || !s.starts_with('0'));
        if ok { s.parse().ok() } else { None }
    }

    /// The record's key under the bucket prefix (`prefix` ends in `/` or
    /// is empty).
    pub fn key(prefix: &str, tenant: &str, app: &str) -> String {
        format!("{prefix}formats/{tenant}/{app}/floor")
    }

    /// The record's key for the app `root` names, under its bucket prefix.
    pub fn key_of(root: &crate::state_root::StateRoot) -> String {
        key(root.prefix(), root.tenant(), root.app())
    }

    /// The record's body for `floor`, of an app that was never encrypted.
    pub fn encode(floor: Minor) -> Vec<u8> {
        encode_record(Record::plain(floor))
    }

    /// The record's body.
    pub fn encode_record(record: Record) -> Vec<u8> {
        let last = match (record.sealed, record.count) {
            (false, 0) => String::new(),
            (true, 0) => format!("{SEALED}\n"),
            (true, count) => format!("{SEALED} {count}\n"),
            (false, count) => format!("{UNSEALED} {count}\n"),
        };
        format!("{HEADER}\n{}\n{last}", record.floor).into_bytes()
    }

    /// The record holds something this version cannot read.
    #[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
    #[error("the app's upgrade floor record is unreadable ({len} bytes); refusing to start")]
    pub struct Unknown {
        /// Its length.
        pub len: usize,
    }

    /// The floor a read of the record gives (`None`: absent, no floor).
    /// Only the exact forms [`encode_record`] writes are read.
    pub fn decode(body: Option<&[u8]>) -> Result<Option<Minor>, Unknown> {
        Ok(decode_record(body)?.map(|record| record.floor))
    }

    /// [`decode`], with all that the record says.
    pub fn decode_record(body: Option<&[u8]>) -> Result<Option<Record>, Unknown> {
        let Some(body) = body else {
            return Ok(None);
        };
        let record = std::str::from_utf8(body).ok().and_then(|text| {
            let rest = text.strip_prefix(HEADER)?.strip_prefix('\n')?;
            let (floor, last) = rest.split_once('\n')?;
            let (major, minor) = floor.split_once('.')?;
            let floor = Minor {
                major: number(major)?,
                minor: number(minor)?,
            };
            // Loosely: what does not encode back is refused below.
            let (sealed, count) = match last.trim_end_matches('\n').split_once(' ') {
                Some((word, count)) => (word == SEALED, count.parse().ok()?),
                None => (!last.is_empty(), 0),
            };
            Some(Record {
                floor,
                sealed,
                count,
            })
        });
        // Nothing but what is written: another last line is a later form.
        match record.filter(|record| encode_record(*record) == body) {
            None => Err(Unknown { len: body.len() }),
            found => Ok(found),
        }
    }

    /// Whether a binary of minor version `this` may start under `floor`:
    /// `Err` with the reason, naming both versions, if the floor is above.
    pub fn allows(floor: Option<Minor>, this: Minor) -> Result<(), String> {
        match floor {
            Some(floor) if floor > this => Err(format!(
                "this app's upgrade was finalized at {floor}: this binary is {this}, older than \
                 the floor, and must not serve it; install {floor} or later"
            )),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_floor_is_absent_exact_or_refused() {
        use floor::{Minor, decode, encode};
        let m = |major, minor| Minor { major, minor };
        assert_eq!(decode(None), Ok(None));
        assert_eq!(encode(m(0, 9)), b"wasmkeep-floor 1\n0.9\n");
        for floor in [m(0, 9), m(0, 10), m(1, 0), m(12, 345)] {
            assert_eq!(decode(Some(&encode(floor))), Ok(Some(floor)));
        }
        for bad in [
            &b""[..],
            b"wasmkeep-floor 1\n",
            b"wasmkeep-floor 1\n0.9",
            b"wasmkeep-floor 1\n0.9\n\n",
            b"wasmkeep-floor 1\r\n0.9\n",
            b"wasmkeep-floor 2\n0.9\n",
            b"wasmkeep-floor 1\n9\n",
            b"wasmkeep-floor 1\n0.9.0\n",
            b"wasmkeep-floor 1\n0.09\n",
            b"wasmkeep-floor 1\n00.9\n",
            b"wasmkeep-floor 1\n+0.9\n",
            b"wasmkeep-floor 1\n0.9 \n",
            b"wasmkeep-floor 1\n0.99999999999\n",
            b" wasmkeep-floor 1\n0.9\n",
            b"wasmkeep-floor 1\n0.9\nstate-sealed",
            b"wasmkeep-floor 1\n0.9\nstate-sealed\n\n",
            b"wasmkeep-floor 1\n0.9\nstate-sealed\nstate-sealed\n",
            b"wasmkeep-floor 1\n0.9\nstate-sealed-only\n",
            b"wasmkeep-floor 1\nstate-sealed\n0.9\n",
        ] {
            assert_eq!(
                decode(Some(bad)),
                Err(floor::Unknown { len: bad.len() }),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn the_floor_of_an_encrypted_app_has_one_more_line() {
        use floor::{decode, decode_record, encode, encode_record};
        let marked = record(19, true);
        let body = b"wasmkeep-floor 1\n0.19\nstate-sealed\n";
        assert_eq!(encode_record(marked), body);
        assert_eq!(decode_record(Some(body)), Ok(Some(marked)));
        assert_eq!(decode(Some(body)), Ok(Some(marked.floor)));
        let body = encode(marked.floor);
        assert_eq!(decode_record(Some(&body)), Ok(Some(record(19, false))));
        assert_eq!(decode_record(None), Ok(None));
    }

    #[test]
    fn a_floor_above_the_binary_stops_it() {
        use floor::{Minor, allows};
        let m = |major, minor| Minor { major, minor };
        assert_eq!(Minor::of_version("0.8.1"), Some(m(0, 8)));
        assert_eq!(Minor::of_version("0.10.0-rc.1"), Some(m(0, 10)));
        assert_eq!(Minor::of_version("1.2.3+build"), Some(m(1, 2)));
        assert_eq!(Minor::of_version("x"), None);
        assert!(allows(None, m(0, 8)).is_ok());
        assert!(allows(Some(m(0, 8)), m(0, 8)).is_ok());
        assert!(allows(Some(m(0, 7)), m(0, 8)).is_ok());
        let why = allows(Some(m(0, 9)), m(0, 8)).unwrap_err();
        assert!(why.contains("0.9") && why.contains("0.8"), "{why}");
        assert!(
            allows(Some(m(0, 10)), m(0, 9)).is_err(),
            "ordered as numbers"
        );
        assert!(allows(Some(m(1, 0)), m(0, 12)).is_err());
    }

    /// What `0.8.1` reads, byte for byte: the body its decoder accepts for
    /// a floor of 0.9. A change to the encoder fails this.
    const FLOOR_0_9_AS_0_8_1_READS_IT: &[u8] = b"wasmkeep-floor 1\n0.9\n";

    /// The floor's writer (ADR 0043, section 3): created when absent,
    /// replaced only upward, never lowered, and nothing written over a
    /// body it cannot read.
    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn the_floor_is_only_raised() {
        use crate::lease::Bucket as _;
        use floor::{Minor, RaiseError, Raised, raise};
        let m = |major, minor| Minor { major, minor };
        let bucket = crate::object_store::ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "wk",
        );
        let key = floor::relative_key("acme", "shop");
        assert_eq!(key, "formats/acme/shop/floor");
        let body = async || bucket.get(&key).await.unwrap().map(|(body, _)| body);
        assert_eq!(raise(&bucket, &key, m(0, 9)).await, Ok(Raised::Created));
        assert_eq!(body().await.as_deref(), Some(FLOOR_0_9_AS_0_8_1_READS_IT));
        // Idempotent, and never downward.
        assert_eq!(
            raise(&bucket, &key, m(0, 9)).await,
            Ok(Raised::Kept(m(0, 9)))
        );
        assert_eq!(
            raise(&bucket, &key, m(0, 8)).await,
            Ok(Raised::Kept(m(0, 9)))
        );
        assert_eq!(body().await.as_deref(), Some(FLOOR_0_9_AS_0_8_1_READS_IT));
        assert_eq!(
            raise(&bucket, &key, m(0, 10)).await,
            Ok(Raised::Replaced(m(0, 9)))
        );
        assert_eq!(body().await, Some(floor::encode(m(0, 10))));
        // Unreadable: fail closed, the body left as it is.
        let (_, version) = bucket.get(&key).await.unwrap().unwrap();
        bucket
            .replace(&key, b"wasmkeep-floor 2\n0.9\n".to_vec(), &version)
            .await
            .unwrap();
        assert_eq!(
            raise(&bucket, &key, m(0, 11)).await,
            Err(RaiseError::Unreadable {
                key: key.clone(),
                len: 21
            })
        );
        assert_eq!(
            body().await.as_deref(),
            Some(&b"wasmkeep-floor 2\n0.9\n"[..])
        );
    }

    /// A lost race is read again: a floor another writer created first is
    /// kept if it is high enough, and raised over if not.
    #[tokio::test]
    async fn a_lost_race_for_the_floor_is_read_again() {
        use crate::lease::{Bucket, BucketError, Version};
        use floor::{Minor, Raised, raise};
        use std::sync::Mutex;
        /// One object; the first read answers "absent" although `rival`
        /// is already there, as a read just before the rival's write.
        #[derive(Debug)]
        struct Racy {
            body: Mutex<(Vec<u8>, u64)>,
            stale_reads: Mutex<u32>,
        }
        impl Bucket for Racy {
            async fn get(&self, _: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
                let mut stale = self.stale_reads.lock().unwrap();
                if *stale > 0 {
                    *stale -= 1;
                    return Ok(None);
                }
                let (body, n) = self.body.lock().unwrap().clone();
                Ok(Some((body, Version(n.to_string()))))
            }
            async fn create(&self, _: &str, _: Vec<u8>) -> Result<Version, BucketError> {
                Err(BucketError::Conflict)
            }
            async fn replace(
                &self,
                _: &str,
                body: Vec<u8>,
                expected: &Version,
            ) -> Result<Version, BucketError> {
                let mut held = self.body.lock().unwrap();
                if expected.0 != held.1.to_string() {
                    return Err(BucketError::Conflict);
                }
                *held = (body, held.1 + 1);
                Ok(Version(held.1.to_string()))
            }
        }
        let m = |major, minor| Minor { major, minor };
        for (rival, want) in [
            (m(0, 9), Raised::Kept(m(0, 9))),
            (m(0, 8), Raised::Replaced(m(0, 8))),
        ] {
            let bucket = Racy {
                body: Mutex::new((floor::encode(rival), 1)),
                stale_reads: Mutex::new(1),
            };
            assert_eq!(raise(&bucket, "k", m(0, 9)).await, Ok(want));
            assert_eq!(bucket.body.lock().unwrap().0, floor::encode(m(0, 9)));
        }
    }

    /// One object. Right before its first conditional write, `rival` writes;
    /// and as many writes as `lost` has entries get no answer, after they landed
    /// (`true`) or without. `over` is written right after the first that landed.
    #[derive(Debug, Default)]
    struct Contended {
        over: std::sync::Mutex<Option<Vec<u8>>>,
        body: std::sync::Mutex<Option<(Vec<u8>, u64)>>,
        rival: std::sync::Mutex<Option<Vec<u8>>>,
        lost: std::sync::Mutex<Vec<bool>>,
        writes: std::sync::atomic::AtomicU32,
    }

    impl Contended {
        fn new(body: Option<Vec<u8>>, rival: Option<Vec<u8>>, lost: Vec<bool>) -> Self {
            Self {
                body: std::sync::Mutex::new(body.map(|body| (body, 1))),
                rival: std::sync::Mutex::new(rival),
                lost: std::sync::Mutex::new(lost),
                ..Self::default()
            }
        }

        fn write(
            &self,
            body: Vec<u8>,
            expected: Option<&crate::lease::Version>,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            use crate::lease::{BucketError, Version};
            self.writes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut held = self.body.lock().unwrap();
            let after = |held: &Option<(Vec<u8>, u64)>| held.as_ref().map_or(1, |(_, n)| n + 1);
            if let Some(rival) = self.rival.lock().unwrap().take() {
                *held = Some((rival, after(&held)));
            }
            let no_answer = || Err(BucketError::Unavailable("no answer".into()));
            let lost = self.lost.lock().unwrap().pop();
            if lost == Some(false) {
                return no_answer();
            }
            let now = held.as_ref().map(|(_, n)| Version(n.to_string()));
            if now.as_ref() != expected {
                return Err(BucketError::Conflict);
            }
            let next = after(&held);
            *held = Some((body, next));
            if let Some(over) = self.over.lock().unwrap().take() {
                *held = Some((over, next + 1));
            }
            if lost.is_some() {
                return no_answer();
            }
            Ok(Version(next.to_string()))
        }

        fn record(&self) -> Option<floor::Record> {
            let held = self.body.lock().unwrap();
            floor::decode_record(held.as_ref().map(|(body, _)| body.as_slice())).unwrap()
        }

        fn writes(&self) -> u32 {
            self.writes.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    impl crate::lease::Bucket for Contended {
        async fn get(
            &self,
            _: &str,
        ) -> Result<Option<(Vec<u8>, crate::lease::Version)>, crate::lease::BucketError> {
            let held = self.body.lock().unwrap().clone();
            Ok(held.map(|(body, n)| (body, crate::lease::Version(n.to_string()))))
        }
        async fn create(
            &self,
            _: &str,
            body: Vec<u8>,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            self.write(body, None)
        }
        async fn replace(
            &self,
            _: &str,
            body: Vec<u8>,
            expected: &crate::lease::Version,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            self.write(body, Some(expected))
        }
    }

    const fn record(minor: u32, sealed: bool) -> floor::Record {
        counted(minor, sealed, 0)
    }

    const fn counted(minor: u32, sealed: bool, count: u64) -> floor::Record {
        floor::Record {
            floor: floor::Minor { major: 0, minor },
            sealed,
            count,
        }
    }

    /// A `finalize` and a `state seal` at once: whichever writes between the
    /// read and the write of the other, both stay.
    #[tokio::test]
    async fn a_raise_and_a_mark_at_once_both_stay() {
        use floor::{Raised, encode_record, mark, raise};
        let m = |minor| floor::Minor { major: 0, minor };
        // The mark lands between the read and the write of a raise.
        let marked = encode_record(record(19, true));
        let bucket = Contended::new(Some(floor::encode(m(19))), Some(marked), vec![]);
        let raised = raise(&bucket, "k", m(20)).await;
        assert_eq!(raised, Ok(Raised::Replaced(m(19))));
        assert_eq!(bucket.record(), Some(record(20, true)));
        assert_eq!(bucket.writes(), 2);
        // The raise, between those of a mark.
        let raised = floor::encode(m(20));
        let bucket = Contended::new(Some(floor::encode(m(19))), Some(raised), vec![]);
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), Some(record(20, true)));
        // Two marks.
        let marked = encode_record(record(19, true));
        let bucket = Contended::new(Some(floor::encode(m(19))), Some(marked), vec![]);
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), Some(record(19, true)));
        assert_eq!(bucket.writes(), 1);
        // No record: none is made up.
        let bucket = Contended::new(None, None, vec![]);
        assert_eq!(mark(&bucket, "k").await, Ok(false));
        assert_eq!((bucket.record(), bucket.writes()), (None, 0));
        // A later raise keeps it, and so does one that has nothing to do.
        let bucket = Contended::new(Some(encode_record(record(19, true))), None, vec![]);
        assert_eq!(raise(&bucket, "k", m(19)).await, Ok(Raised::Kept(m(19))));
        let raised = raise(&bucket, "k", m(21)).await;
        assert_eq!(raised, Ok(Raised::Replaced(m(19))));
        assert_eq!(bucket.record(), Some(record(21, true)));
    }

    /// A write without an answer is looked for, not sent again blind.
    #[tokio::test]
    async fn a_floor_written_without_an_answer_is_read_back() {
        use floor::{RaiseError, Raised, mark, raise};
        let m = |minor| floor::Minor { major: 0, minor };
        let old = || Some(floor::encode(m(19)));
        for (landed, writes) in [(true, 1), (false, 2)] {
            let bucket = Contended::new(old(), None, vec![landed]);
            let raised = raise(&bucket, "k", m(20)).await;
            assert_eq!(raised, Ok(Raised::Replaced(m(19))), "landed: {landed}");
            assert_eq!(bucket.record(), Some(record(20, false)));
            assert_eq!(bucket.writes(), writes);
            let bucket = Contended::new(old(), None, vec![landed]);
            mark(&bucket, "k").await.unwrap();
            assert_eq!(bucket.record(), Some(record(19, true)));
            assert_eq!(bucket.writes(), writes);
        }
        // Not landed, and another wrote meanwhile: over what is there now.
        let marked = floor::encode_record(record(19, true));
        let bucket = Contended::new(old(), Some(marked), vec![false]);
        raise(&bucket, "k", m(20)).await.unwrap();
        assert_eq!(bucket.record(), Some(record(20, true)));
        // Landed, and a mark was put over it before it was read back: the floor
        // was raised here, so the nodes are to be listed again after the wait.
        let bucket = Contended::new(old(), None, vec![true]);
        *bucket.over.lock().unwrap() = Some(floor::encode_record(record(20, true)));
        let raised = raise(&bucket, "k", m(20)).await;
        assert_eq!(raised, Ok(Raised::Replaced(m(19))));
        assert_eq!(bucket.record(), Some(record(20, true)));
        assert_eq!(bucket.writes(), 1);
        // A bucket that takes nothing is given up.
        let bucket = Contended::new(old(), None, vec![false; 9]);
        let gave_up = mark(&bucket, "k").await;
        assert!(matches!(gave_up, Err(RaiseError::Bucket(_))));
        assert_eq!(bucket.record(), Some(record(19, false)));
        assert_eq!(bucket.writes(), 3);
    }

    /// From a floor of 0.27 the last line carries a count, and an app whose
    /// mark was taken off says so: four shapes, each read at any floor.
    #[test]
    fn the_last_line_carries_a_count_from_0_27() {
        use floor::{decode_record, encode_record};
        for (record, body) in [
            (
                counted(27, true, 1),
                &b"wasmkeep-floor 1\n0.27\nstate-sealed 1\n"[..],
            ),
            (
                counted(27, false, 2),
                b"wasmkeep-floor 1\n0.27\nstate-unsealed 2\n",
            ),
            (
                counted(30, true, u64::MAX),
                b"wasmkeep-floor 1\n0.30\nstate-sealed 18446744073709551615\n",
            ),
            (
                counted(19, false, 7),
                b"wasmkeep-floor 1\n0.19\nstate-unsealed 7\n",
            ),
            (record(27, true), b"wasmkeep-floor 1\n0.27\nstate-sealed\n"),
            (record(27, false), b"wasmkeep-floor 1\n0.27\n"),
        ] {
            assert_eq!(encode_record(record), body);
            assert_eq!(decode_record(Some(body)), Ok(Some(record)));
        }
        for bad in [
            &b"wasmkeep-floor 1\n0.27\nstate-sealed 0\n"[..],
            b"wasmkeep-floor 1\n0.27\nstate-unsealed 0\n",
            b"wasmkeep-floor 1\n0.27\nstate-unsealed\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 01\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed +1\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed  1\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 1 \n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 1",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 1\n\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 18446744073709551616\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed 1\nstate-unsealed 2\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed\nstate-sealed 1\n",
            b"wasmkeep-floor 1\n0.27\nstate-open 1\n",
            b"wasmkeep-floor 1\n0.27\nstate-sealed one\n",
        ] {
            assert_eq!(
                decode_record(Some(bad)),
                Err(floor::Unknown { len: bad.len() }),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    /// The record's decoder as 0.22 to 0.26 have it, byte for byte: what
    /// their nodes and commands read, and nothing else.
    fn read_by_0_26(body: &[u8]) -> bool {
        let Ok(text) = std::str::from_utf8(body) else {
            return false;
        };
        let read = || {
            let rest = text.strip_prefix("wasmkeep-floor 1")?.strip_prefix('\n')?;
            let (floor, sealed) = rest.split_once('\n')?;
            let (major, minor) = floor.split_once('.')?;
            let number = |s: &str| {
                let ok = !s.is_empty()
                    && s.bytes().all(|b| b.is_ascii_digit())
                    && (s == "0" || !s.starts_with('0'));
                if ok { s.parse::<u32>().ok() } else { None }
            };
            let sealed = if sealed.is_empty() {
                ""
            } else {
                "state-sealed\n"
            };
            Some(format!(
                "wasmkeep-floor 1\n{}.{}\n{sealed}",
                number(major)?,
                number(minor)?
            ))
        };
        read().is_some_and(|again| again.as_bytes() == body)
    }

    /// One object whose version is its body, as a bucket's is that names a
    /// version by a hash of the content: a body that comes back brings its
    /// version back. While `holding`, writes get no answer and are kept, to
    /// land later ([`Self::land`]), each on the condition it was sent with.
    #[derive(Debug, Default)]
    struct ByContent {
        body: std::sync::Mutex<Option<Vec<u8>>>,
        holding: std::sync::atomic::AtomicBool,
        held: std::sync::Mutex<Vec<(Vec<u8>, Option<crate::lease::Version>)>>,
        written: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl ByContent {
        fn at(record: floor::Record) -> Self {
            Self {
                body: std::sync::Mutex::new(Some(floor::encode_record(record))),
                ..Self::default()
            }
        }

        fn version(body: &[u8]) -> crate::lease::Version {
            crate::lease::Version(String::from_utf8_lossy(body).into_owned())
        }

        fn write(
            &self,
            body: Vec<u8>,
            expected: Option<&crate::lease::Version>,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            use crate::lease::BucketError;
            if self.holding.load(std::sync::atomic::Ordering::SeqCst) {
                self.held.lock().unwrap().push((body, expected.cloned()));
                return Err(BucketError::Unavailable("no answer".into()));
            }
            let mut now = self.body.lock().unwrap();
            if now.as_deref().map(Self::version).as_ref() != expected {
                return Err(BucketError::Conflict);
            }
            self.written.lock().unwrap().push(body.clone());
            let version = Self::version(&body);
            *now = Some(body);
            Ok(version)
        }

        /// What `command` sends while nothing answers: one request and the
        /// copies of it, none of which landed yet.
        async fn unanswered<T>(&self, command: impl Future<Output = T>) -> T {
            self.holding
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let said = command.await;
            self.holding
                .store(false, std::sync::atomic::Ordering::SeqCst);
            said
        }

        /// The oldest request that got no answer lands now, if the bucket
        /// still takes it.
        fn land(&self) -> bool {
            let (body, expected) = self.held.lock().unwrap().remove(0);
            self.write(body, expected.as_ref()).is_ok()
        }

        fn record(&self) -> floor::Record {
            let held = self.body.lock().unwrap();
            floor::decode_record(held.as_deref()).unwrap().unwrap()
        }
    }

    impl crate::lease::Bucket for ByContent {
        async fn get(
            &self,
            _: &str,
        ) -> Result<Option<(Vec<u8>, crate::lease::Version)>, crate::lease::BucketError> {
            let held = self.body.lock().unwrap().clone();
            Ok(held.map(|body| {
                let version = Self::version(&body);
                (body, version)
            }))
        }
        async fn create(
            &self,
            _: &str,
            body: Vec<u8>,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            self.write(body, None)
        }
        async fn replace(
            &self,
            _: &str,
            body: Vec<u8>,
            expected: &crate::lease::Version,
        ) -> Result<crate::lease::Version, crate::lease::BucketError> {
            self.write(body, Some(expected))
        }
    }

    /// `state give-up-sealing` takes the mark off and gets no answer; `state
    /// seal` then encrypts the app. `first`: a copy of the request landed
    /// before the seal marked the floor. Then another copy arrives. Whether
    /// the floor says at the end that the app is encrypted.
    async fn sealed_after_a_late_unmark(minor: u32, first: bool) -> bool {
        use floor::{mark, unmark};
        let bucket = ByContent::at(record(minor, true));
        let gave_up = bucket.unanswered(unmark(&bucket, "k")).await;
        assert!(gave_up.is_err(), "{gave_up:?}");
        if first {
            assert!(bucket.land());
            assert!(!bucket.record().sealed);
        }
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert!(bucket.record().sealed);
        while !bucket.held.lock().unwrap().is_empty() {
            bucket.land();
        }
        bucket.record().sealed
    }

    /// From 0.27 no body is written twice, so a request that was to replace
    /// an earlier one finds a later one, however it reads.
    #[tokio::test]
    async fn a_late_unmark_does_not_land_on_a_later_mark() {
        for first in [false, true] {
            assert!(sealed_after_a_late_unmark(27, first).await, "{first}");
            assert!(sealed_after_a_late_unmark(28, first).await, "{first}");
        }
    }

    /// The known gap, below a floor of 0.27: the record has two bodies, which
    /// is all that the nodes of 0.22 to 0.26 read, so the mark of an encrypted
    /// app comes off. `cluster upgrade finalize` to 0.27 closes it. If this
    /// fails, the gap is closed there too: say so in ADR 0051.
    #[tokio::test]
    async fn known_gap_below_0_27_a_late_unmark_lands_on_a_later_mark() {
        for first in [false, true] {
            assert!(!sealed_after_a_late_unmark(26, first).await, "{first}");
        }
    }

    /// Readers first: below a floor of 0.27 nothing is written that 0.22 to
    /// 0.26 do not read, whatever is done to the record. From it, every mark
    /// and unmark writes a body that was never there.
    #[tokio::test]
    async fn the_count_is_written_only_from_a_floor_of_0_27() {
        use floor::{Raised, mark, raise, unmark};
        let m = |minor| floor::Minor { major: 0, minor };
        let bucket = ByContent::at(record(22, false));
        for _ in 0..3 {
            assert_eq!(mark(&bucket, "k").await, Ok(true));
            assert_eq!(mark(&bucket, "k").await, Ok(true));
            unmark(&bucket, "k").await.unwrap();
            unmark(&bucket, "k").await.unwrap();
        }
        mark(&bucket, "k").await.unwrap();
        assert_eq!(
            raise(&bucket, "k", m(26)).await,
            Ok(Raised::Replaced(m(22)))
        );
        unmark(&bucket, "k").await.unwrap();
        mark(&bucket, "k").await.unwrap();
        assert_eq!(bucket.record(), record(26, true));
        let below = std::mem::take(&mut *bucket.written.lock().unwrap());
        assert_eq!(below.len(), 10);
        for body in &below {
            assert!(read_by_0_26(body), "{:?}", String::from_utf8_lossy(body));
        }
        // The raise keeps the line as it is: the floor's number is what changes.
        assert_eq!(
            raise(&bucket, "k", m(27)).await,
            Ok(Raised::Replaced(m(26)))
        );
        assert_eq!(bucket.record(), record(27, true));
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), counted(27, true, 1));
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), counted(27, true, 2));
        unmark(&bucket, "k").await.unwrap();
        unmark(&bucket, "k").await.unwrap();
        assert_eq!(bucket.record(), counted(27, false, 4));
        assert_eq!(
            raise(&bucket, "k", m(28)).await,
            Ok(Raised::Replaced(m(27)))
        );
        assert_eq!(raise(&bucket, "k", m(28)).await, Ok(Raised::Kept(m(28))));
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), counted(28, true, 5));
        let written = std::mem::take(&mut *bucket.written.lock().unwrap());
        let unique: std::collections::BTreeSet<_> = written.iter().collect();
        assert_eq!((written.len(), unique.len()), (7, 7));
        for body in written.iter().filter(|body| body.ends_with(b"5\n")) {
            assert!(!read_by_0_26(body));
        }
        // An app that was never marked, and one without a record.
        let bucket = ByContent::at(record(27, false));
        unmark(&bucket, "k").await.unwrap();
        assert_eq!(bucket.record(), counted(27, false, 1));
        let bucket = ByContent::default();
        assert_eq!(mark(&bucket, "k").await, Ok(false));
        unmark(&bucket, "k").await.unwrap();
        assert!(bucket.written.lock().unwrap().is_empty());
    }

    /// A counted mark that got no answer is looked for: what landed is not
    /// written a second time under the next count.
    #[tokio::test]
    async fn a_counted_mark_without_an_answer_is_read_back() {
        use floor::{RaiseError, mark};
        for (landed, writes) in [(true, 1), (false, 2)] {
            let old = Some(floor::encode_record(counted(27, true, 3)));
            let bucket = Contended::new(old, None, vec![landed]);
            assert_eq!(mark(&bucket, "k").await, Ok(true), "landed: {landed}");
            assert_eq!(bucket.record(), Some(counted(27, true, 4)));
            assert_eq!(bucket.writes(), writes);
        }
        // Another mark between the read and the write: one more.
        let old = Some(floor::encode_record(counted(27, true, 3)));
        let rival = Some(floor::encode_record(counted(27, true, 4)));
        let bucket = Contended::new(old, rival, vec![]);
        assert_eq!(mark(&bucket, "k").await, Ok(true));
        assert_eq!(bucket.record(), Some(counted(27, true, 5)));
        // The last number: nothing written.
        let last = Some(floor::encode_record(counted(27, true, u64::MAX)));
        let bucket = Contended::new(last, None, vec![]);
        let spent = mark(&bucket, "k").await;
        assert_eq!(spent, Err(RaiseError::Spent { key: "k".into() }));
        assert_eq!(bucket.writes(), 0);
    }

    /// A node's version line (ADR 0043, section 5): three numbers, then
    /// build or pre-release text. It agrees with the parse `0.8.1` applies
    /// to its own version wherever it accepts.
    #[test]
    fn a_nodes_version_line_is_three_numbers() {
        use floor::Minor;
        let m = |major, minor| Minor { major, minor };
        for (line, want) in [
            ("0.8.1", m(0, 8)),
            ("0.9.0+0a1b2c3d4e5f", m(0, 9)),
            ("0.10.0-rc.1", m(0, 10)),
            ("1.2.3+build.7", m(1, 2)),
        ] {
            assert_eq!(Minor::of_node_version(line), Some(want), "{line}");
            assert_eq!(Minor::of_version(line), Some(want), "{line}");
        }
        for line in [
            "", "1", "0.9", "0.9.x", "0.09.1", "0.9.1.2", "v0.9.1", "0.9.+a",
        ] {
            assert_eq!(Minor::of_node_version(line), None, "{line:?}");
        }
        assert_eq!(m(0, 9).previous(), Some(m(0, 8)));
        assert_eq!(m(1, 0).previous(), None);
        assert_eq!(m(0, 9).next(), m(0, 10));
        assert_eq!(floor::in_force(None), m(0, 8));
        assert_eq!(floor::in_force(Some(m(0, 9))), m(0, 9));
    }

    #[test]
    fn the_floor_is_beside_the_format_setting() {
        let root = crate::state_root::StateRoot::new("wk", "acme", "shop");
        assert_eq!(floor::key_of(&root), "wk/formats/acme/shop/floor");
        assert_eq!(floor::key("", "acme", "shop"), "formats/acme/shop/floor");
        let k = floor::key("p/", "acme", "shop");
        let root = crate::state_root::StateRoot::new("p/", "acme", "shop");
        for family in crate::state_root::Family::ALL {
            assert!(!k.starts_with(&*root.key(family, "")), "{family:?}");
        }
    }

    #[test]
    fn the_setting_is_absent_exact_or_refused() {
        assert_eq!(decode(None), Ok(AppFormat::Version1));
        assert_eq!(decode(Some(ENABLED_BODY)), Ok(AppFormat::RecordedHead));
        for bad in [
            &b""[..],
            b"wasmkeep-recorded-head 1",
            b"wasmkeep-recorded-head 1\n\n",
            b"wasmkeep-recorded-head 2\n",
            b"wasmkeep-recorded-head 1\r\n",
            b" wasmkeep-recorded-head 1\n",
        ] {
            assert_eq!(
                decode(Some(bad)),
                Err(Unknown { len: bad.len() }),
                "{bad:?}"
            );
        }
    }

    /// A prefix given with or without its slash (the CLI trims it, a
    /// server's configuration may not) names the same key.
    #[test]
    fn a_prefix_names_one_key_however_it_is_written() {
        use crate::state_root::StateRoot;
        let want = "wk/formats/acme/shop/recorded-head";
        for prefix in ["wk", "wk/"] {
            assert_eq!(key_of(&StateRoot::new(prefix, "acme", "shop")), want);
        }
        assert_eq!(
            key_of(&StateRoot::new("", "acme", "shop")),
            "formats/acme/shop/recorded-head"
        );
    }

    #[test]
    fn the_key_is_outside_state_and_apps() {
        let k = key("p/", "acme", "shop");
        assert_eq!(k, "p/formats/acme/shop/recorded-head");
        let root = crate::state_root::StateRoot::new("p/", "acme", "shop");
        for family in crate::state_root::Family::ALL {
            assert!(!k.starts_with(&*root.key(family, "")), "{family:?}");
        }
        assert!(!k.starts_with("p/apps/") && !k.starts_with("p/state/"));
    }
}
