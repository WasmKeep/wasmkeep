//! `wasmkeep certificate`: the certificates that nodes order (`docs/deploy/https.md`),
//! through the bucket.

use std::path::PathBuf;

use clap::{Args, Subcommand};
use wasmkeep_cli::changes::Operation;
use wasmkeep_server::https::bucket::CertificateStore;
use wasmkeep_server::https::retry::{Cleared, Replace, Retried, retry};
use wasmkeep_server::secrets::SecretsKey;

#[derive(Debug, Subcommand)]
pub(crate) enum CertificateCommand {
    /// Have a hostname's certificate ordered again now, once you mended what
    /// `cluster status` says is wrong: a node waits longer after each failure,
    /// up to a day. The next one that looks orders within a minute, if a
    /// certificate is due. At most three are ordered for a name in seven
    /// days, whatever this command is told.
    Retry(RetryArgs),
}

#[derive(Debug, Args)]
pub(crate) struct RetryArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,
    /// The app that has the hostname, as TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
    /// The hostname.
    #[arg(long, value_name = "NAME")]
    host: String,
    /// Order another certificate in place of the current one, good as it is:
    /// for the authority that every node is set to now, if that is another
    /// one than before, or if its private key is no secret any more.
    /// It is served until then.
    #[arg(long)]
    replace: bool,
    /// The key that sealed the account at the certificate authority is lost:
    /// put a new account in its place, sealed with --key, and order a
    /// certificate that --key does not open anew too. Refused while --key
    /// opens both. The old account is left as it is at the authority, and
    /// nothing of the app but its certificates needs it.
    #[arg(long, requires = "keys")]
    new_account: bool,
    /// The app's secrets key file, as its nodes have it: with --new-account.
    /// Given twice during a key change: either key opens, the first one seals.
    #[arg(long = "key", value_name = "FILE", requires = "new_account")]
    keys: Vec<PathBuf>,
}

pub(crate) fn run(command: &CertificateCommand) -> anyhow::Result<()> {
    let CertificateCommand::Retry(args) = command;
    args.record.report(retry_one(args))
}

fn retry_one(args: &RetryArgs) -> anyhow::Result<()> {
    let keys: Vec<SecretsKey> = (args.keys.iter())
        .map(|p| SecretsKey::load(p))
        .collect::<Result<_, _>>()?;
    let (tenant, app) = &args.app;
    let (bucket, prefix) = crate::open_bucket(&args.bucket)?;
    crate::refuse_deleted(&bucket, &prefix, tenant, app)?;
    let host = args.host.trim_end_matches('.').to_ascii_lowercase();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let operation = if args.new_account {
        Operation::CertificateNewAccount
    } else {
        Operation::CertificateRetry
    };
    let recording = args.record.recording();
    let change = recording.change(&bucket, &prefix, Some((tenant, app)), operation);
    let seals = keys.first().cloned();
    let store = CertificateStore::new(bucket, &prefix, tenant, app, keys);
    let said = rt.block_on(change.run(async {
        let replace = Replace {
            account: seals.as_ref(),
            certificate: args.replace,
        };
        let done = retry(&store, &host, replace).await?;
        told(&format!("{tenant}/{app}"), &host, done)
    }))?;
    println!("{said}");
    Ok(())
}

/// What `done` means, and what comes next.
fn told(app: &str, host: &str, done: Retried) -> anyhow::Result<String> {
    let done = match done {
        Retried::Unknown => anyhow::bail!(
            "no node of {app} ever ordered a certificate for {host}: is it one of the app's \
             hostnames in the node file, with [certificates] auto = true?"
        ),
        Retried::Held(node, until) => anyhow::bail!(
            "{node} orders a certificate for {host} right now, or stopped while it did: another \
             node goes on after {}. Nothing was changed",
            crate::status::date(until)
        ),
        Retried::Changed => {
            anyhow::bail!("a node wrote at the same moment: run this again")
        }
        Retried::Opens => anyhow::bail!(
            "the account of {app} and the certificate of {host} open with this key: nothing was \
             replaced. Without --new-account, only the wait is cleared"
        ),
        Retried::Cleared(done) => done,
    };
    let Cleared {
        waited_until_ms,
        full_until_ms,
        failures,
        why,
        new_account,
        given_up,
    } = done;
    let mut out = Vec::new();
    if new_account {
        out.push(format!(
            "{app} has a new account for certificates, sealed with this key, in place of one that \
             it did not open. The authority hears of it at the next order."
        ));
    }
    if let Some(seq) = given_up {
        out.push(format!(
            "{host}: another certificate is ordered in place of number {seq}. Nodes that have \
             that one serve it until then."
        ));
    }
    if let Some(why) = why {
        out.push(format!(
            "{host}: {failures} failed in a row, the last because: {why}"
        ));
    }
    out.push(match (full_until_ms, waited_until_ms) {
        (Some(until), _) => format!(
            "{host}: three certificates were ordered in seven days, so the next is not before {}: \
             the authority would refuse more.",
            crate::status::date(until)
        ),
        (None, Some(until)) => format!(
            "{host}: it waited until {}. The next node that looks orders within a minute, if a \
             certificate is due.",
            crate::status::date(until)
        ),
        (None, None) if given_up.is_some() => {
            format!("{host}: the nodes order it within an hour.")
        }
        (None, None) => format!(
            "{host}: nothing held it back. The next node that looks orders, if a certificate is \
             due. To replace one that is good, pass --replace."
        ),
    });
    Ok(out.join("\n"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code
    use super::*;

    #[test]
    fn each_end_says_what_comes_next() {
        let told = |done| told("acme/shop", "shop.test", done);
        for (done, says) in [
            (Retried::Unknown, "[certificates] auto"),
            (Retried::Held("n1".into(), 0), "n1 orders"),
            (Retried::Changed, "again"),
            (Retried::Opens, "nothing was replaced"),
        ] {
            let e = told(done).unwrap_err().to_string();
            assert!(e.contains(says), "{e}");
        }
        let why = Some("403".to_owned());
        let waited = Cleared {
            waited_until_ms: Some(1_800_000_000_000),
            failures: 3,
            why,
            ..Cleared::default()
        };
        let said = told(Retried::Cleared(waited.clone())).unwrap();
        assert!(
            said.contains("3 failed in a row, the last because: 403"),
            "{said}"
        );
        assert!(
            said.contains("2027-01-15 08:00 UTC") && said.contains("within a minute"),
            "{said}"
        );
        let full = Cleared {
            full_until_ms: Some(1_800_000_000_000),
            new_account: true,
            given_up: Some(4),
            ..waited
        };
        let said = told(Retried::Cleared(full)).unwrap();
        for says in ["new account", "number 4", "seven days"] {
            assert!(said.contains(says), "{said}");
        }
        assert!(!said.contains("within a minute"), "{said}");
    }
}
