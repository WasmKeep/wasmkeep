//! The bucket of the test kit, and the short leases of the nodes on it.
//!
//! With the leases of a cluster a start waits 15 s for one that may still run. The kit
//! kills a node and starts the next many times in a test, and knows that the first is dead.
//! So its nodes have leases of a second.
//!
//! **Two nodes with different lease timings on one bucket can both run an actor.** So the
//! short ones cannot be asked for: they come with a [`KitBucket`], and there is one only
//! after the bucket has shown, through the client that the node will use, that it is the
//! kit's own ([`KitBucket::open`]). A node is given a port of 127.0.0.1 and a secret, on
//! its standard input: no address, no `AWS_*` variable, no option and no file's key.
//!
//! The proof is asked for once, at the start, and on purpose: a node ends with its kit, and
//! a server that took the port later would still have to accept what the secret signs.
//!
//! One node at a time. A second one beside it needs more than this: a node waits a second
//! at least for a peer's heartbeat, longer than the 600 ms after which these timings count
//! a peer as gone.

use std::io::{BufRead as _, IsTerminal as _};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use object_store::ObjectStoreExt as _;
use sha2::{Digest as _, Sha256};
use wasmkeep_server::{ClusterConfig, LeaseConfig};

use crate::WatchedBucket;

pub mod bucket;

/// The kit's bucket, as `--bucket` names it. It holds one app, at its root.
pub const BUCKET_URL: &str = "s3://wasmkeep-test-kit";
const BUCKET: &str = "wasmkeep-test-kit";
const REGION: &str = "us-east-1";
/// The first word of the line that the kit writes to a node, with the version of its form.
const HANDOFF: &str = "wasmkeep-test-kit-1";
/// Under it the kit's server answers a nonce. A key of no app.
const PROOF: &str = "test-kit-proof";

/// What the kit writes to a node's standard input: one line. The input stays open for as
/// long as the kit runs.
pub fn handoff(port: u16, secret: &str) -> String {
    format!("{HANDOFF} {port} {secret}\n")
}

/// What the kit's server answers for the key [`PROOF`]`/NONCE`. No other server can: it
/// does not have the secret.
pub fn proof(secret: &str, nonce: &str) -> String {
    let said = Sha256::digest(format!("{HANDOFF}\n{secret}\n{nonce}"));
    format!("{said:x}")
}

/// The nonce of a request for a proof; `None` for any other key.
pub fn asked_for_proof(key: &str) -> Option<&str> {
    key.strip_prefix(PROOF)?.strip_prefix('/')
}

/// A bucket that has shown to be the test kit's own, on this machine.
#[derive(Debug)]
pub struct KitBucket {
    port: u16,
    secret: String,
}

impl KitBucket {
    /// The bucket that standard input names, once it has proved itself. The process ends
    /// with the kit from here on: its input is open as long as that runs.
    ///
    /// # Errors
    /// No kit started this process, or what listens at the port is not its bucket.
    pub fn from_stdin() -> anyhow::Result<Self> {
        let mut line = String::new();
        // Nobody types it.
        if !std::io::stdin().is_terminal() {
            std::io::stdin()
                .lock()
                .read_line(&mut line)
                .context("reading standard input")?;
        }
        let bucket = Self::open(&line)?;
        std::thread::spawn(|| {
            let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
            // As the kit kills it: nothing is released.
            crate::server_log::exit(1);
        });
        Ok(bucket)
    }

    /// The bucket that `line` names ([`handoff`]), once it has proved itself.
    ///
    /// # Errors
    /// As [`Self::from_stdin`].
    pub fn open(line: &str) -> anyhow::Result<Self> {
        let words: Vec<&str> = line.split_whitespace().collect();
        let [HANDOFF, port, secret] = words[..] else {
            anyhow::bail!(
                "this command is a part of the test kit, which starts it: run your tests, not this"
            );
        };
        let this = Self {
            port: port.parse().context("the kit's port")?,
            secret: secret.to_owned(),
        };
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
        let nonce: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
        let key = object_store::path::Path::from(format!("{PROOF}/{nonce}"));
        // Both clients, as the node uses both.
        let opened = this.watched()?;
        let answers = async {
            let mut said = Vec::new();
            for client in [&opened.store, &opened.once] {
                said.push(client.get(&key).await?.bytes().await?);
            }
            anyhow::Ok(said)
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let limit = Duration::from_secs(5);
        let said = runtime
            .block_on(async { tokio::time::timeout(limit, answers).await })
            .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer")));
        let want = proof(&this.secret, &nonce);
        let right = |said: Vec<bytes::Bytes>| said.iter().all(|s| s[..] == *want.as_bytes());
        anyhow::ensure!(
            said.is_ok_and(right),
            "what listens on 127.0.0.1:{port} is not the bucket of the test kit that started this \
             node: a node with the kit's short leases runs on no other"
        );
        Ok(this)
    }

    /// The clients of a node. Nothing of the environment is read.
    ///
    /// # Errors
    /// A client could not be built.
    pub fn watched(&self) -> anyhow::Result<WatchedBucket> {
        let attempts = wasmkeep_server::settle::Settle::new();
        let builder = crate::bucket_http::Connector::kit(Arc::clone(&attempts)).for_stores(
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(BUCKET)
                .with_endpoint(format!("http://127.0.0.1:{}", self.port))
                .with_allow_http(true)
                .with_region(REGION)
                .with_access_key_id(BUCKET)
                .with_secret_access_key(&self.secret),
        );
        let opening = "opening the test kit's bucket";
        Ok(WatchedBucket {
            store: Arc::new(builder.clone().build().context(opening)?),
            once: crate::once_store_of(builder.clone()).context(opening)?,
            files: crate::file_requests_of(builder).context(opening)?,
            prefix: String::new(),
            attempts,
        })
    }

    /// Gives a node of this bucket the kit's timings: the only place in the binary that
    /// sets others than a cluster's.
    pub fn shorten(&self, cluster: &mut ClusterConfig) {
        // Of a second; the next node waits 200 ms more. One machine: its clocks agree.
        cluster.lease = LeaseConfig::new_unchecked(1_000, 200, 200, 100);
        cluster.heartbeat = Duration::from_millis(200);
        cluster.alarm_sweep = Duration::from_millis(500);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kits_timings_are_safe_ones() {
        // As `LeaseConfig::new` checks them.
        let kit = KitBucket {
            port: 1,
            secret: String::new(),
        };
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let mut cluster = ClusterConfig::over_one_client("a", "http://127.0.0.1:2", store);
        assert_eq!(cluster.lease, LeaseConfig::default_safe());
        kit.shorten(&mut cluster);
        let checked = LeaseConfig::new(1_000, 200, 200, 100);
        assert_eq!(checked, Ok(cluster.lease));
        assert!(cluster.heartbeat.as_millis() * 3 <= u128::from(cluster.lease.ttl_ms()));
    }

    #[test]
    fn a_line_that_is_not_the_kits_opens_nothing() {
        for line in [
            "",
            "\n",
            "wasmkeep-test-kit-1",
            "wasmkeep-test-kit-1 80",
            "wasmkeep-test-kit-2 80 secret",
            "wasmkeep-test-kit-1 80 secret more",
            "wasmkeep-test-kit-1 example.com:80 secret",
            "wasmkeep-test-kit-1 http://10.0.0.1 secret",
        ] {
            assert!(KitBucket::open(line).is_err(), "{line:?}");
        }
        // Nobody listens there.
        let e = KitBucket::open("wasmkeep-test-kit-1 1 secret").unwrap_err();
        assert!(e.to_string().contains("is not the bucket"), "{e}");
    }
}
