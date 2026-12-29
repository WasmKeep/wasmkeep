# Deploy from GitHub Actions

Build the app in one job and deploy its files in another.
Only the deploy step gets the bucket credentials. A deploy makes a version
current in the bucket. Each node picks it up on its own.

## Before the first run

This example updates an existing app. Start with the Rust counter from
`wasmkeep new shop --lang rust --app acme/shop`, with the contents of
`shop` at the root of the repository. Commit `counter/Cargo.lock` after
building once. Make the [first deploy](../cluster-deploying.md#deploying)
yourself. That lets you check the bucket, establish the app's upgrade
floor and, if you use encryption, keep the secrets key off the runner.
After that first encrypted deploy, leave `encrypt = true` out of the
artifact. Encryption stays on and the deploy needs no access to data keys.

Protect `main` and the GitHub environment `production`. Allow only that
branch and require approval. Review the commit, workflow and app before
approving. The app you publish runs with the app's rights on the nodes.
A check of where the files came from cannot tell you what the code does.

Set the environment variable `AWS_REGION` and the environment secrets
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in GitHub. For another
[endpoint](three-nodes.md#connection-settings-by-provider), also pass
`AWS_ENDPOINT` in the deploy step's `env`. For temporary credentials
pass `AWS_SESSION_TOKEN` there too. Prefer short-lived credentials through
GitHub OIDC where the provider supports it. Restrict the trust to this
repository and environment and grant `id-token: write` only to the deploy
job for that exchange.

## The workflow

Save this as `.github/workflows/deploy.yml`. Replace `FULL_COMMIT` with
the full 40-character commit of the WasmKeep release you reviewed. The
action runs [the installer](../../scripts/install.sh) from that same
commit. The separate `version` input picks the CLI release. The pinned
cosign installer supplies cosign 3. Without it the signature check stops
the job before a deploy.

```yaml
name: Deploy shop
on:
  push:
    branches: [main]
permissions: {}
jobs:
  build:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262
        with:
          persist-credentials: false
      - name: Build and package the counter
        run: |
          rustup target add wasm32-wasip2
          cargo build --manifest-path counter/Cargo.toml --locked --release --target wasm32-wasip2
          file=counter/target/wasm32-wasip2/release/counter.wasm
          mkdir -p "out/$(dirname "$file")"
          cp "$file" "out/$file"
          cp wasmkeep.toml out/
      - uses: actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02
        with:
          name: shop-${{ github.run_id }}-${{ github.run_attempt }}
          path: out/
          if-no-files-found: error

  deploy:
    needs: build
    runs-on: ubuntu-latest
    environment: production
    concurrency:
      group: deploy-example-prod-acme-shop
      cancel-in-progress: false
    steps:
      - uses: actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093
        with:
          name: shop-${{ github.run_id }}-${{ github.run_attempt }}
          path: app
      - uses: sigstore/cosign-installer@756fe2d284c7292c4e9b62c8a28f1e5629c59532
      - uses: WasmKeep/wasmkeep/.github/actions/deploy@FULL_COMMIT
        id: publish
        env:
          AWS_REGION: ${{ vars.AWS_REGION }}
          AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
          AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
        with:
          version: '0.28.0'
          app: acme/shop
          bucket: s3://example/prod
          project: app/wasmkeep.toml
```

Use the same concurrency group for every workflow in this repository that
deploys to this bucket, prefix and app. A new run must not cancel a switch.
The download takes its artifact from this run and attempt alone, so the
deploy job cannot be run again without the build. The deploy job checks
out no code and runs no build.

**"Re-run all jobs" on an old run builds its old commit and, once
approved, puts that version back.** Look at the commit before you approve.

The action refuses events of pull requests, runs that one started, and
forks. It cannot see that another workflow, started by a comment or by
hand, built the code of a pull request. Do not use it in such a workflow.
The environment's branch rule and approval are the protection there.

Copy every component, plain configuration file and asset the
[project file](../project-file.md) names, keeping the same paths. Include
no local values or secrets. The action passes `--no-build --confined`.
On Unix, `--confined` requires a project file, refuses absolute paths
and `..` in it, and follows no symbolic link, even to the project itself.
Only the rules of a scheduled job's time zone come from the runner's
`/usr/share/zoneinfo`.
If the file has build commands, pass `--no-build` when using the flag by
hand too. The action checks that `app` matches the file. To approve a
changed deploy with assets, add `yes: 'true'` under `with`. It defaults
to false. Removing assets needs no prompt.

## The bucket key

For the counter above, scope the grants to `prod/` in `example`.
The following paths are relative to that prefix. The app already has a
current floor and uses ordinary strict writes.

A deploy looks for objects that are normally absent, and a permission
error there stops it before it writes anything. AWS S3 reports an absent
object as missing only to a key with `s3:ListBucket` on the bucket without
a condition on the prefix. Such a key can list the name of every object in
the bucket, so give the cluster a bucket of its own there. Try the key with
a deploy that changes nothing.

- Read `control/changed` for the connection check and
  `formats/acme/shop/floor` for the upgrade check. List and read
  `nodes/` for the live nodes. Allow create and read under `probe/clock/`
  for the clock check. Delete there is only for cleaning up the probes.
- Under `apps/acme/shop/`, read `deleted`, `restoring`, `recreated` and
  `current`. Read, list and create files in the version directories
  (16 hex digits). Allow conditional writes of `current` and writes of
  `changed`.
- Only for static assets, under `apps/acme/shop/_assets/`, list
  `collecting/` and `content/`. Read and create under `content/` and
  `index/`. Deleting there is needed only to repair a corrupt object.
  Read and write the job's markers under `deploying/` and delete them
  for cleanup.
- Allow [create only](buckets.md#change-history) under
  `changes/acme/shop/` for the intent and outcome. Both use
  `s3:PutObject` with `If-None-Match: *`. History reads and pruning
  are separate. Collection of old versions is best effort. Without the
  extra listing, marker and delete rights, arrange it separately.

Give this job no rights to actor state, app secrets, data keys or other
apps. In particular, keep `state/` and `apps/acme/shop/secrets/` out
of the grant. Give it no cluster keys, no right to change the nodes or
the floor and no secrets key file. It never finalizes a cluster.

## Read the result

`wasmkeep deploy --json` prints one object on stdout. The plan and
warnings go to stderr. The object gives `app` and the four action
outputs, for example `steps.publish.outputs.result`. The output
`version` is the app version, `seq` its deploy sequence and `request_id`
the id in [app changes](changes.md). Missing identifiers are null in
JSON and empty in the action. On failure the version and sequence can
be a proposal. A step that GitHub cancels or times out can leave no
`result` at all: treat that as uncertain.

| Result | Meaning |
| --- | --- |
| `deployed` | The bucket switched. Check the nodes separately. |
| `unchanged` | The same version and sequence were kept. Missing files may have been repaired. |
| `refused` | No version switched. The step failed. |
| `uncertain` | The switch may have landed, a later check failed, the outcome could not be saved after switching, or the deploy ended without a result. The step failed. |

**Do not retry an uncertain deploy blindly.** With an operator's read
access, run these in order.

```sh
wasmkeep app changes --bucket s3://example/prod --app acme/shop
wasmkeep cluster status --bucket s3://example/prod
```

Find the request id and operator `gh-<run id>`. Compare the proposed
version and sequence with the current ones. An intent alone proves
nothing. Check readiness on the nodes, then decide whether any work
remains. The action never retries or rolls back.
