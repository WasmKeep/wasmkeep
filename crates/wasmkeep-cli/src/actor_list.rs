//! `wasmkeep actor list`: the actors of one class whose history the
//! bucket holds, read from the bucket's listing alone. It is the inventory
//! a sharded map's `check` needs after a restore (ADR 0049, section 9):
//! the restored directory and keeper can omit a shard that still serves,
//! the bucket cannot. Reads only: it writes no key, claims nothing and
//! wakes no actor.

use clap::Args;
use object_store::path::Path as Key;
use serde_json::json;
use wasmkeep_cluster::state_root::{Family, StateRoot};

#[derive(Debug, Args)]
pub(crate) struct ListArgs {
    /// The app, TENANT/APP.
    #[arg(value_name = "TENANT/APP", value_parser = crate::parse_app)]
    app: (String, String),

    /// The class whose actors to list.
    class: String,

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables; read access is enough).
    #[arg(long)]
    bucket: String,

    /// Only the shards of this sharded map (actors named `MAP.<n>`), in
    /// number order, then the highest number: what `Admin::check` takes.
    #[arg(long)]
    map: Option<String>,

    /// Print JSON instead of lines, for scripts.
    #[arg(long)]
    json: bool,
}

/// The actor names of a class, from the common prefixes of its history
/// folder (`folder` ends in `/`). A name shortened with a hash cannot be
/// told back: it is returned as an error, never skipped.
pub(crate) fn names_in(
    folder: &str,
    prefixes: impl IntoIterator<Item = String>,
) -> anyhow::Result<Vec<String>> {
    let mut names = Vec::new();
    for p in prefixes {
        let Some(segment) = p
            .strip_prefix(folder)
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| !s.is_empty() && !s.contains('/'))
        else {
            anyhow::bail!("an unexpected key in the listing: {p}");
        };
        let encoded = Key::from_url_path(segment)
            .map_err(|e| anyhow::anyhow!("an unreadable key in the listing: {segment}: {e}"))?;
        let name = wasmkeep_storage::decode_segment(encoded.as_ref()).ok_or_else(|| {
            anyhow::anyhow!(
                "the actor stored as {segment} has a name shortened with a hash, which \
                 cannot be read back; the listing is incomplete"
            )
        })?;
        names.push(name);
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// The shards of `map` among `names` (`MAP.<n>`, `n` written without a
/// leading zero), by number, and the highest number.
pub(crate) fn shards_of(names: &[String], map: &str) -> (Vec<(u64, String)>, Option<u64>) {
    let mut shards: Vec<(u64, String)> = names
        .iter()
        .filter_map(|name| {
            let n = name.strip_prefix(map)?.strip_prefix('.')?;
            let number: u64 = n.parse().ok()?;
            (number.to_string() == n).then(|| (number, name.clone()))
        })
        .collect();
    shards.sort();
    let highest = shards.last().map(|s| s.0);
    (shards, highest)
}

pub(crate) fn run(args: &ListArgs) -> anyhow::Result<()> {
    let (tenant, app) = &args.app;
    wasmkeep_runtime::ActorAddress::new(tenant, &args.class, "check")
        .map_err(|e| anyhow::anyhow!("invalid class {:?}: {e}", args.class))?;
    let (store, prefix) = wasmkeep_cli::open_bucket_unchecked(&args.bucket)?;
    crate::check_layout(&args.bucket, &store, &prefix, tenant)?;
    let root = StateRoot::new(&prefix, tenant, app);
    let key = Key::from(root.bucket_key(Family::History, &args.class));
    let folder = format!("{key}/");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // Every page of the listing: `list_with_delimiter` reads them all.
    let listing = rt
        .block_on(wasmkeep_server::history::list_with_delimiter(&store, &key))
        .map_err(|e| anyhow::anyhow!("listing {folder}: {e}"))?;
    let names = names_in(
        &folder,
        listing
            .common_prefixes
            .iter()
            .map(|p| format!("{}/", p.as_ref())),
    )?;
    match &args.map {
        None if args.json => println!("{:#}", json!({ "class": args.class, "actors": names })),
        None => {
            for n in &names {
                println!("{n}");
            }
        }
        Some(map) => {
            let (shards, highest) = shards_of(&names, map);
            if args.json {
                let list: Vec<&String> = shards.iter().map(|s| &s.1).collect();
                println!(
                    "{:#}",
                    json!({ "class": args.class, "map": map, "shards": list, "highest": highest })
                );
            } else {
                for (_, name) in &shards {
                    println!("{name}");
                }
                match highest {
                    Some(h) => println!("highest: {h}"),
                    None => println!("highest: none (no shard of {map} in the bucket)"),
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_in_a_bucket_prefix_with_a_percent_sign() {
        let root = StateRoot::new("team%blue", "acme", "shop");
        let key = Key::from(root.bucket_key(Family::History, "kv"));
        let encoded = wasmkeep_storage::encode_segment("room/a%b");
        let actor = Key::from(root.bucket_key(Family::History, &format!("kv/{encoded}")));
        assert_eq!(
            names_in(&format!("{key}/"), [format!("{actor}/")]).unwrap(),
            ["room/a%b"]
        );
    }

    #[test]
    fn names_come_from_the_folders_and_a_hashed_one_is_an_error() {
        let folder = "p/state/t/a/actors/kv/";
        let names = names_in(
            folder,
            [
                "p/state/t/a/actors/kv/users.1/",
                "p/state/t/a/actors/kv/users.0/",
                "p/state/t/a/actors/kv/users/",
                "p/state/t/a/actors/kv/users.10/",
                "p/state/t/a/actors/kv/%2552oom/",
            ]
            .map(String::from),
        )
        .unwrap();
        assert_eq!(names, ["Room", "users", "users.0", "users.1", "users.10"]);
        assert!(names_in(folder, ["p/state/t/a/actors/other/x/".to_owned()]).is_err());
        let hashed = wasmkeep_storage::encode_segment(&"x".repeat(400));
        assert!(wasmkeep_storage::decode_segment(&hashed).is_none());
        assert!(names_in(folder, [format!("{folder}{hashed}/")]).is_err());
    }

    #[test]
    fn the_shards_of_a_map_by_number_and_the_highest() {
        let names: Vec<String> = [
            "users", "users.0", "users.1", "users.10", "users.2", "users.02", "users.x",
            "people.7", "users2.9",
        ]
        .map(String::from)
        .to_vec();
        let (shards, highest) = shards_of(&names, "users");
        let numbers: Vec<u64> = shards.iter().map(|s| s.0).collect();
        assert_eq!(numbers, [0, 1, 2, 10]);
        assert_eq!(highest, Some(10));
        assert_eq!(shards_of(&names, "none"), (vec![], None));
    }
}
