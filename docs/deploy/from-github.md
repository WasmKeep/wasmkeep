# Deploy from GitHub Actions

Build your app in one job and deploy it in another. Only the deploy job gets the
bucket's credentials.

## Before the first run

1. **Deploy once yourself** ([how](deploying.md)). If the app is to be
   [encrypted](encrypting-an-app.md), this keeps the secrets key off GitHub.
   Then leave `encrypt = true` out of the file that you publish: with it, a
   deploy also reads the data keys. Encryption stays on.
2. **Protect the branch `main`.**
3. **Create the GitHub environment `production`.** Allow only `main`, and
   require an approval.
4. In that environment, set the variable `AWS_REGION` and the secrets
   `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. If your provider needs
   [an endpoint](buckets.md#connection-settings-by-provider), also pass
   `AWS_ENDPOINT` in the `env` of the deploy step.
5. Commit your `Cargo.lock`.

Short-lived credentials are better, if your provider accepts GitHub OIDC. Limit
the trust to this repository and environment, give `id-token: write` to the
deploy job only, and pass `AWS_SESSION_TOKEN` too.

**Read the commit before you approve.** What you publish runs with the app's
rights on your nodes.

## The workflow

This is for an app made with `wasmkeep new shop --lang rust --app acme/shop`, at
the root of the repository. Save it as `.github/workflows/deploy.yml`.

Replace `FULL_COMMIT` with the 40-character commit of the WasmKeep release.
`version` is the WasmKeep version that your nodes run.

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
          version: '0.31.0'
          app: acme/shop
          bucket: s3://example/prod
          project: app/wasmkeep.toml
```

- **Copy every file that `wasmkeep.toml` names** into the artifact, with the
  same paths: components, configuration, assets. Add no secrets.
- If the app has static assets, add `yes: 'true'` under `with`, to accept a
  changed deploy.
- Use the same `concurrency` group in every workflow that deploys this app.
- The action checks the signature of the `wasmkeep` that it installs. Without
  cosign 3 it stops.
- **"Re-run all jobs" on an old run deploys the old commit again.**
- To try again after a failure, use "Re-run all jobs" too. The deploy job alone
  does not find the files of an earlier attempt.

The action refuses pull requests and forks. **It cannot see that another
workflow built the code of a pull request**, for example one started by a
comment. Do not use it there.

It runs `wasmkeep deploy --no-build --confined`. `--confined` refuses absolute
paths, `..` and symbolic links in the project.

## Read the result

The step has the outputs `version`, `seq`, `request_id` and `result`, for
example `steps.publish.outputs.result`. `wasmkeep deploy --json` prints the
same.

| `result` | Meaning |
| --- | --- |
| `deployed` | The version is current in the bucket. Check the nodes separately |
| `unchanged` | It was current already |
| `refused` | The version did not change. The step failed |
| `uncertain`, or no result | It may have changed. The step failed, was cancelled or timed out |

**Do not simply retry an uncertain deploy.** Look first:

```sh
wasmkeep app changes --bucket s3://example/prod --app acme/shop
wasmkeep cluster status --bucket s3://example/prod
```

Find the request id and the operator `gh-<run id>`. Compare the version and
`seq` with the current ones. A failed run can show a version that never became
current. The action never retries or rolls back.

## Limit the credentials

Give this job only what a deploy needs. **Never give it `state/`,
`apps/acme/shop/secrets/`, the rights of other apps, or the secrets key.** Paths
are below your prefix, `prod/` here:

| Path | Rights |
| --- | --- |
| `control/changed`, `formats/acme/shop/floor` | Read |
| `formats/acme/shop/recorded-head`, only for `peer-held` or `gated` writes | Read |
| `nodes/` | List, read |
| `probe/clock/` | Create, read. Delete is only for cleaning |
| `apps/acme/shop/deleted`, `restoring`, `recreated` | Read |
| `apps/acme/shop/current` | Read, conditional write |
| `apps/acme/shop/changed` | Write |
| `apps/acme/shop/<16 hex digits>/` | List, read, create |
| `changes/acme/shop/` | [Create only](buckets.md#rights-for-the-record-of-changes) |
| `apps/acme/shop/_assets/`, only for static assets | List `collecting/` and `content/`. Read and create `content/` and `index/`. Read, write and delete `deploying/`. Deleting in `content/` and `index/` is only for repairs |

- **On AWS S3, the key also needs `s3:ListBucket` on the bucket, without a
  condition on the prefix.** Otherwise S3 answers "denied" for an object that
  does not exist, and the deploy stops. The key can then list every name in the
  bucket, so give the cluster a bucket of its own.
- Without rights to delete, old versions stay. Remove them
  [separately](deploying.md#deploying-static-assets).
- To test the key, run a deploy that changes nothing.
