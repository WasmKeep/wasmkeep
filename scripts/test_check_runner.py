"""Exercise the real runner with disposable repositories and command stubs."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent


class Runner(unittest.TestCase):
    NOTES = ('# WasmKeep 1.2\n\nNew.\n\n[All versions](../../CHANGELOG.md)\n\n'
             '## 1.2.3 (2026-12-09)\n\n- A point.\n\n**Full notes**\n\nNotes.\n')

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        for name in ('check.sh', 'doctor.sh', 'release-notes.sh', 'release_bump.py', 'connect-suites.sh'):
            shutil.copy2(SCRIPTS / name, self.root / 'scripts' / name)
        self.write('CHANGELOG.md', '# Changelog\n')
        self.write('docs/changelog/1.2.md', self.NOTES)
        self.write('docs/changelog/unreleased.md', '# Unreleased\n')
        for name in ('docs-site.sh', 'cli-reference.sh', 'licenses.sh', 's3-suites.sh', 'languages.sh',
                     'package-rust-sdk.sh', 'next-release-suites.sh'):
            self.write('scripts/' + name, '#!/bin/sh\necho "' + name + '" >> "$CALLS"\n', executable=True)
        for name in ('test_check_benchmark_paths.py', 'test_check_runner.py'):
            self.write('scripts/' + name, '')
        # A workflow for actionlint, when it is installed: --full lints them.
        self.write('.github/workflows/ci.yml', 'name: CI\non: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n')
        self.write('Cargo.toml', '[workspace.package]\nversion = "1.2.3"\nrust-version = "1.97"\n')
        self.write('crates/wasmkeep-server/Cargo.toml', '[package]\nname = "wasmkeep-server"\n')
        self.write('sim/Cargo.toml', '[package]\nname = "wasmkeep-sim"\n')
        self.write('sdks/python/test/run.sh', '#!/bin/sh\necho "python-sdk-tests" >> "$CALLS"\n', executable=True)
        self.write('sdks/c/test/run.sh', '#!/bin/sh\necho "c-sdk-tests" >> "$CALLS"\n', executable=True)
        self.write('sdks/c/test/run-http.sh', '#!/bin/sh\necho "c-sdk-body-tests" >> "$CALLS"\n', executable=True)
        self.write('sdks/d/test/run.sh', '#!/bin/sh\necho "d-sdk-body-tests" >> "$CALLS"\n', executable=True)
        self.write('sdks/moonbit/test/run.sh', '#!/bin/sh\necho "moonbit-sdk-body-tests" >> "$CALLS"\n', executable=True)
        self.write('sdks/go/go.mod', '')
        self.write('sdks/typescript/node_modules/.keep', '')
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        stub = '''#!/bin/bash
name=${0##*/}
printf '%s %s flags=%s seeds=%s pg=%s redis=%s mysql=%s nats=%s\\n' "$name" "$*" "${RUSTFLAGS:-}" "${WASMKEEP_SIM_SEEDS:-}" \
  "${WASMKEEP_TEST_POSTGRES_URL:-}" "${WASMKEEP_TEST_REDIS_URL:-}" "${WASMKEEP_TEST_MYSQL_URL:-}" \
  "${WASMKEEP_TEST_NATS_URL:-}" >> "$CALLS"
if [[ -n "${FAIL_MATCH:-}" && "$name $*" == *"$FAIL_MATCH"* ]]; then exit 9; fi
case "$name $*" in
  'rustc --print target-libdir --target wasm32-wasip2') echo \"$TARGET_LIBDIR\" ;;
  'rustup toolchain list') echo 1.97.0-x86_64-unknown-linux-gnu ;;
esac
'''
        # The tools scripts/doctor.sh asks of --full's languages step, so the
        # runner's tests pass on a machine without them (CI's script tests).
        for name in ('cargo', 'rustup', 'rustc', 'mdbook', 'python3', 'go', 'npm', 'wasm-tools', 'wit-bindgen',
                     'clang', 'node', 'tinygo', 'componentize-py', 'ldc2'):
            self.write('bin/' + name, stub, executable=True)
        # No container runtime unless a test gives one: the real docker or
        # podman further on PATH is never reached.
        for name in ('docker', 'podman'):
            self.write('bin/' + name, '#!/bin/sh\necho "' + name + ' $*" >> "$CALLS"\nexit 1\n', executable=True)
        self.env = {k: v for k, v in os.environ.items()
                    if k not in ('WASMKEEP_TEST_THREADS', 'WASMKEEP_TEST_POSTGRES_URL')}
        self.env.update(PATH=str(self.bin) + os.pathsep + os.environ['PATH'], CALLS=str(self.root / 'calls'))
        self.write('target-libs/libcore-test.rlib', '')
        self.env['TARGET_LIBDIR'] = str(self.root / 'target-libs')
        self.env.pop('CHECK_BASE', None)
        self.env.pop('FAIL_MATCH', None)
        # The MoonBit body tests need a core bundled under MOON_HOME: none here.
        self.env['MOON_HOME'] = str(self.root / 'no-moon')
        self.git('init', '-q')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('add', '.')
        self.git('-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture')
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')

    def write(self, path, content, executable=False):
        path = self.root / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        if executable:
            path.chmod(0o755)

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.root, env=self.env, check=True, capture_output=True)

    def run_check(self, *args, fail=None):
        env = dict(self.env)
        if fail:
            env['FAIL_MATCH'] = fail
        result = subprocess.run(['bash', 'scripts/check.sh', *args], cwd=self.root, env=env, capture_output=True, text=True)
        calls = (self.root / 'calls').read_text() if (self.root / 'calls').exists() else ''
        return result, calls

    def test_docs_need_no_rust_or_site_builder(self):
        self.write('docs/note.md', 'A note\n')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('check-benchmark-paths.py --range ', calls)
        self.assertIn('check-docs.py docs/note.md', calls)
        self.assertNotIn('cargo ', calls)
        self.assertNotIn('docs-site.sh', calls)

    def test_affected_crate_and_dependents(self):
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('-E (rdeps(wasmkeep-server)) - binary(cluster_over_tls)', calls)
        self.assertIn('clippy --workspace --all-targets --locked -- -D warnings', calls)
        self.assertNotIn('cargo test ', calls)
        # What it did not run is listed.
        self.assertIn('the cluster suite over TLS', result.stdout)
        self.assertIn('the S3 suites', result.stdout)
        self.assertNotIn('s3-suites.sh', calls)

    def test_replication_runs_simulation(self):
        self.write('crates/wasmkeep-cluster/Cargo.toml', '[package]\nname = "wasmkeep-cluster"\n')
        self.write('crates/wasmkeep-cluster/src/replication.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('flags=--cfg madsim seeds=200', calls)

    def test_server_code_runs_no_simulation(self):
        # The simulations build wasmkeep-sim and wasmkeep-cluster only.
        self.write('crates/wasmkeep-server/src/actor.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('madsim', calls)

    def test_wit_copies_are_checked_even_when_the_directories_are_missing(self):
        # The strict checker's real files and drift cases are covered by
        # test_sync_wit.py; the runner must invoke it without directory guards.
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('python3 -I scripts/sync-wit.py --check', calls)

    def test_a_wit_check_failure_stops_before_builds(self):
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check(fail='python3 -I scripts/sync-wit.py --check')
        self.assertEqual(result.returncode, 9, result.stderr)
        self.assertNotIn('cargo ', calls)

    def test_a_long_changelog_page_warns_and_passes(self):
        for page, limit in (('CHANGELOG.md', 14000), ('docs/changelog/unreleased.md', 8000)):
            with self.subTest(page=page):
                self.write(page, self.NOTES + '.' * (limit - len(self.NOTES)))
                result, _ = self.run_check()
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn('warning: ' + page, result.stdout)
                self.write(page, self.NOTES + '.' * (limit - len(self.NOTES) + 1))
                result, _ = self.run_check()
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f'warning: {page} is {limit + 1} bytes, over {limit}: ', result.stdout)
        # A minor version's page holds every patch of it, however long.
        self.write('docs/changelog/1.2.md', self.NOTES + '.' * 60000)
        result, _ = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('docs/changelog/1.2.md', result.stdout)

    def test_a_version_without_notes_fails(self):
        for version, page in (('1.2.4', 'docs/changelog/1.2.md'), ('1.3.0', 'docs/changelog/1.3.md')):
            with self.subTest(version=version):
                self.write('Cargo.toml', f'[workspace.package]\nversion = "{version}"\nrust-version = "1.97"\n')
                result, _ = self.run_check()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'{page} has no notes of {version}', result.stderr)
                self.write(page, self.NOTES.replace('1.2.3', version))
                result, _ = self.run_check()
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_s3_runs_the_s3_suites(self):
        result, calls = self.run_check('--s3')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('s3-suites.sh', calls)
        self.assertNotIn('the S3 suites', result.stdout)

    def docker(self, ready=True):
        # `logs` answers as a PgBouncer listening on whatever port it was
        # given (`LISTEN_PORT=N` among the run's arguments, kept in a file).
        self.write('bin/docker', '''#!/bin/sh
echo "docker $*" >> "$CALLS"
for a in "$@"; do
  case "$a" in LISTEN_PORT=*) echo "${a#LISTEN_PORT=}" > "$CALLS.pgbouncer" ;; esac
done
case "$1" in
  port) echo 127.0.0.1:55432 ;;
  exec) [ -n "%s" ] || exit 1 ;;
  logs)
    [ -f "$CALLS.pgbouncer" ] && echo "LOG listening on 127.0.0.1:$(cat "$CALLS.pgbouncer")"
    [ -z "%s" ] || echo "[INF] Server is ready" ;;
esac
exit 0
''' % ('ready' if ready else '', 'ready' if ready else ''), executable=True)

    def given_pair_and_pooler(self):
        """The failover pair and the PgBouncer named, so that none is started."""
        self.env['WASMKEEP_TEST_POSTGRES_PRIMARY_URL'] = 'postgres://u:secret@primary.invalid/x'
        self.env['WASMKEEP_TEST_POSTGRES_STANDBY_URL'] = 'postgres://u:secret@standby.invalid/x'
        self.env['WASMKEEP_TEST_PGBOUNCER_URL'] = 'postgres://u:secret@pgbouncer.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_CLUSTER'] = 'node1.invalid:7000,node2.invalid:7000'
        self.env['WASMKEEP_TEST_REDIS_SENTINEL'] = 'redis://:secret@s1.invalid:26379'
        self.env['WASMKEEP_TEST_REDIS_SENTINEL_MASTER'] = 'mymaster'

    def given_mysql(self):
        """The MySQL, the MariaDB and the MySQL failover pair named, so that none is started."""
        self.env['WASMKEEP_TEST_MYSQL_URL'] = 'mysql://u:secret@mysql.invalid/x'
        self.env['WASMKEEP_TEST_MARIADB_URL'] = 'mysql://u:secret@mariadb.invalid/x'
        self.env['WASMKEEP_TEST_MYSQL_FIRST_URL'] = 'mysql://u:secret@first.invalid/x'
        self.env['WASMKEEP_TEST_MYSQL_SECOND_URL'] = 'mysql://u:secret@second.invalid/x'

    def given_nats(self):
        """The NATS server named, so that none is started."""
        self.env['WASMKEEP_TEST_NATS_URL'] = 'nats://u:secret@nats.invalid:4222'

    def test_connect_without_a_runtime_is_listed_as_not_run(self):
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('== not run', result.stdout)
        self.assertIn('the PostgreSQL suites (no docker or podman answering', result.stdout)
        self.assertNotIn('docker run', calls)
        self.assertNotIn('nextest run --build-jobs', calls)

    def test_connect_without_suites_says_so_and_starts_nothing(self):
        self.docker()
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('\ndocker ', '\n' + calls)
        self.assertNotIn('nextest', calls)
        self.assertIn('- no connect suites yet', result.stdout)
        self.assertIn('selected checks passed', result.stdout)
        # With --full too, beside the other not-run lines.
        result, _ = self.run_check('--full', '--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('- no connect suites yet', result.stdout)
        self.assertNotIn('the PostgreSQL suites (the connector): --connect', result.stdout)

    def test_a_container_that_does_not_start_fails_the_run(self):
        self.docker()
        self.write('bin/docker', (self.bin / 'docker').read_text().replace('case "$1" in', 'case "$1" in\n  run) exit 125 ;;'),
                   executable=True)
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        result, calls = self.run_check('--connect')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('selected checks passed', result.stdout)
        self.assertNotIn('nextest run --build-jobs', calls)

    def test_podman_when_docker_does_not_answer(self):
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        self.docker()
        os.rename(self.bin / 'docker', self.bin / 'podman')
        self.write('bin/podman', (self.bin / 'podman').read_text().replace('docker $*', 'podman $*'), executable=True)
        self.write('bin/docker', '#!/bin/sh\necho "docker $*" >> "$CALLS"\nexit 1\n', executable=True)
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('podman run', calls)
        self.assertIn('pg=postgres://postgres:connect-test@127.0.0.1:55432/connect_test', calls)
        self.assertIn('podman rm -f', calls)
        self.assertNotIn('docker run', calls)

    def test_connect_runs_the_connect_suites_against_the_container(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        self.write('crates/wasmkeep-server/tests/cluster/connect.rs', '')
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('-p wasmkeep-server --locked --test connect_postgres --test cluster'
                      ' -E binary(/^connect_/) | (binary(=cluster) & test(/^connect::/))', calls)
        self.assertIn('pg=postgres://postgres:connect-test@127.0.0.1:55432/connect_test', calls)
        self.assertNotIn('PostgreSQL suites', result.stdout.split('== not run')[-1])

    def test_connect_starts_a_valkey_beside_the_given_database(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('valkey/valkey', calls)
        self.assertIn('redis=redis://127.0.0.1:55432', calls)
        self.assertIn('docker rm -f wasmkeep-connect-valkey-', calls)
        # Under docker the restart test is not run, and says so.
        self.assertIn('the Redis restart test (docker', result.stdout)

    def test_connect_uses_the_given_database_without_a_container(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        self.given_pair_and_pooler()
        self.given_mysql()
        self.given_nats()
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('\ndocker ', '\n' + calls)
        self.assertIn('nats=nats://u:secret@nats.invalid:4222', calls)
        # The MySQL suite against each server named, MariaDB's second.
        self.assertIn('mysql=mysql://u:secret@mysql.invalid/x', calls)
        self.assertIn('--locked --test connect_mysql flags=', calls)
        self.assertIn('mysql=mysql://u:secret@mariadb.invalid/x', calls)
        self.assertIn('redis=redis://:secret@cache.invalid', calls)
        self.assertIn('the Redis restart test', result.stdout)
        self.assertIn('--test connect_postgres -E', calls)
        self.assertIn('pg=postgres://u:secret@db.invalid/x', calls)
        self.assertNotIn('secret', result.stdout + result.stderr)

    def test_connect_starts_the_failover_pair_and_a_pgbouncer_beside_the_given_database(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid:5432/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        # The pair on a network of its own; the standby streams from the
        # primary.
        self.assertIn('docker network create wasmkeep-connect-net-', calls)
        self.assertIn('pg_basebackup -h wasmkeep-connect-primary-', calls)
        # PgBouncer in transaction mode in front of the given database,
        # and the PostgreSQL suite run again through it.
        self.assertIn('POOL_MODE=transaction', calls)
        self.assertIn('DATABASE_URL=postgres://u:secret@db.invalid:5432/x', calls)
        self.assertRegex(calls, r'pg=postgres://u:secret@127\.0\.0\.1:\d+/x')
        self.assertIn('--locked --test connect_postgres flags=', calls)
        for c in ('primary', 'standby', 'pgbouncer'):
            self.assertIn('docker rm -f wasmkeep-connect-' + c + '-', calls)
        self.assertIn('docker network rm wasmkeep-connect-net-', calls)
        self.assertNotIn('secret', result.stdout + result.stderr)

    def test_connect_starts_a_valkey_cluster_of_three_primaries(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_redis_cluster.rs', '')
        self.given_pair_and_pooler()
        del self.env['WASMKEEP_TEST_REDIS_CLUSTER']
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        # Three nodes on the host's network, each announcing 127.0.0.1,
        # made one cluster; each removed at the end.
        self.assertEqual(calls.count('--cluster-enabled yes'), 3)
        self.assertIn('--network host', calls)
        self.assertIn('--cluster-announce-ip 127.0.0.1', calls)
        self.assertRegex(calls, r'valkey-cli --cluster create 127\.0\.0\.1:\d+ 127\.0\.0\.1:\d+ 127\.0\.0\.1:\d+')
        self.assertEqual(calls.count('docker rm -f wasmkeep-connect-vcluster-'), 3)
        self.assertNotIn('the Redis cluster', result.stdout.split('== not run')[-1])

    def test_connect_starts_a_valkey_primary_its_replica_and_three_sentinels(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_redis_sentinel.rs', '')
        self.given_pair_and_pooler()
        del self.env['WASMKEEP_TEST_REDIS_SENTINEL']
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        # A primary, a replica of it and three sentinels watching it, on
        # the host's network; each removed at the end.
        self.assertRegex(calls, r'--replicaof 127\.0\.0\.1 \d+')
        self.assertEqual(calls.count('exec valkey-sentinel'), 3)
        self.assertIn('sentinel monitor mymaster 127.0.0.1', calls)
        self.assertEqual(calls.count('docker rm -f wasmkeep-connect-vsentinel-'), 5)
        self.assertNotIn('the Redis Sentinel', result.stdout.split('== not run')[-1])

    def test_connect_starts_a_mysql_and_a_mariadb_and_the_mysql_failover_pair(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_mysql.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        self.given_pair_and_pooler()
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('docker.io/library/mysql:8.4.6', calls)
        self.assertIn('docker.io/library/mariadb:11.8.9', calls)
        # One login over TLS fills MySQL's cache before the suite runs.
        self.assertIn('mysql -h 127.0.0.1 -uroot -pconnect-test --ssl-mode=REQUIRED', calls)
        self.assertIn('mysql=mysql://root:connect-test@127.0.0.1:55432/connect_test', calls)
        self.assertIn('--locked --test connect_mysql flags=', calls)
        for c in ('mysql', 'mariadb', 'mysql-first', 'mariadb-second'):
            self.assertIn('docker rm -f wasmkeep-connect-' + c + '-', calls)
        self.assertNotIn('MySQL suites (no docker', result.stdout)

    def test_connect_starts_a_nats_server_with_jetstream(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_nats.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        self.given_pair_and_pooler()
        self.given_mysql()
        result, calls = self.run_check('--connect')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('docker.io/library/nats:2.12.2 -js --user k2natsuser --pass connect-test', calls)
        self.assertIn('nats=nats://k2natsuser:connect-test@127.0.0.1:55432', calls)
        self.assertIn('--locked --test connect_nats', calls)
        self.assertIn('docker rm -f wasmkeep-connect-nats-', calls)
        self.assertNotIn('the NATS suite (no docker', result.stdout)

    def test_a_nats_server_that_never_starts_fails_the_run(self):
        self.docker(ready=False)
        self.write('crates/wasmkeep-server/tests/connect_nats.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        self.given_pair_and_pooler()
        self.given_mysql()
        self.write('bin/sleep', '#!/bin/sh\nexit 0\n', executable=True)
        result, calls = self.run_check('--connect')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('nextest run --build-jobs', calls)
        self.assertIn('docker rm -f wasmkeep-connect-nats-', calls)

    def test_a_mysql_that_never_answers_fails_the_run(self):
        self.docker(ready=False)
        self.write('crates/wasmkeep-server/tests/connect_mysql.rs', '')
        self.env['WASMKEEP_TEST_POSTGRES_URL'] = 'postgres://u:secret@db.invalid/x'
        self.env['WASMKEEP_TEST_REDIS_URL'] = 'redis://:secret@cache.invalid'
        self.given_pair_and_pooler()
        self.write('bin/sleep', '#!/bin/sh\nexit 0\n', executable=True)
        result, calls = self.run_check('--connect')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('nextest run --build-jobs', calls)
        self.assertIn('docker rm -f wasmkeep-connect-mysql-', calls)

    def test_connect_failure_propagates_and_removes_the_container(self):
        self.docker()
        self.write('crates/wasmkeep-server/tests/connect_postgres.rs', '')
        result, calls = self.run_check('--connect', fail='--test connect_postgres')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('selected checks passed', result.stdout)
        self.assertIn('docker rm -f wasmkeep-connect-', calls)

    def test_without_connect_the_postgresql_suites_are_listed(self):
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('the PostgreSQL suites (the connector): --connect', result.stdout)
        self.assertIn("the feed's PostgreSQL target tests, where selected", result.stdout)
        self.assertNotIn('\ndocker ', '\n' + calls)
        # A documentation change lists nothing gated on a database.
        (self.root / 'crates/wasmkeep-server/src/error.rs').unlink()
        (self.root / 'calls').unlink()
        self.write('docs/note.md', 'A note\n')
        result, _ = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('PostgreSQL', result.stdout)

    def test_simulation_only_runs_real_simulation(self):
        self.write('sim/tests/example.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('cargo test -p wasmkeep-sim --locked --target-dir target/madsim', calls)
        self.assertIn('clippy -p wasmkeep-sim --locked --all-targets --target-dir target/madsim'
                      ' -- -D warnings flags=--cfg madsim', calls)
        self.assertNotIn('nextest run', calls)

    def test_full_runs_every_simulation_at_200_seeds(self):
        self.write('sim/tests/madsim_drain.rs', '')
        self.write('sim/tests/madsim_node_lease.rs', '')
        self.git('add', '.')
        self.git('-c', 'commit.gpgsign=false', 'commit', '-qm', 'sims')
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        result, calls = self.run_check('--full')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--lib --test madsim_drain --test madsim_node_lease flags=--cfg madsim'
                      ' seeds=200', calls)

    def test_deep_runs_every_simulation_one_at_a_time(self):
        self.write('sim/tests/madsim_drain.rs', '')
        self.write('sim/tests/madsim_node_lease.rs', '')
        self.git('add', '.')
        self.git('-c', 'commit.gpgsign=false', 'commit', '-qm', 'sims')
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        env = dict(self.env, CHECK_DEEP_SEEDS='50')
        result = subprocess.run(['bash', 'scripts/check.sh', '--deep'], cwd=self.root, env=env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = (self.root / 'calls').read_text()
        for name in ('madsim_drain', 'madsim_node_lease'):
            self.assertIn('--release --target-dir target/madsim-release --test ' + name
                          + ' -- --nocapture --test-threads 1 flags=--cfg madsim seeds=50', calls)
        self.assertIn('deep: madsim_node_lease 50 seeds in', result.stdout)
        self.assertTrue(list((self.root / 'target' / 'deep').glob('*-50.log')))

    def test_deep_fails_when_a_simulation_fails_and_still_runs_the_rest(self):
        self.write('sim/tests/madsim_drain.rs', '')
        self.write('sim/tests/madsim_node_lease.rs', '')
        self.git('add', '.')
        self.git('-c', 'commit.gpgsign=false', 'commit', '-qm', 'sims')
        self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')
        env = dict(self.env, CHECK_DEEP_SEEDS='50', FAIL_MATCH='--test madsim_drain ')
        result = subprocess.run(['bash', 'scripts/check.sh', '--deep'], cwd=self.root, env=env,
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('deep: madsim_drain 50 seeds in', result.stdout)
        self.assertIn('(exit 9)', result.stdout)
        self.assertIn('--test madsim_node_lease -- --nocapture',
                      (self.root / 'calls').read_text())
        self.assertIn('deep: failed: madsim_drain', result.stderr)

    def test_script_only_runs_script_tests(self):
        self.write('scripts/change.py', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('test_check_runner.py', calls)
        self.assertIn('test_check_benchmark_paths.py', calls)
        self.assertNotIn('cargo ', calls)

    def test_benchmark_shell_runs_preflight(self):
        self.write('bench/preflight.sh', '#!/bin/bash\ntrue\n')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('nextest run -p wasmkeep-compare --test preflight --locked', calls)

    def test_shared_inputs_run_workspace(self):
        self.write('wit/new.wit', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('nextest run --workspace --locked --no-fail-fast -E all() - binary(cluster_over_tls) flags=', calls)

    def test_test_threads_cap_reaches_nextest(self):
        self.write('wit/new.wit', '')
        self.env['WASMKEEP_TEST_THREADS'] = '3'
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('binary(cluster_over_tls) --test-threads 3 flags=', calls)
        self.env['WASMKEEP_TEST_THREADS'] = 'x'
        result, _ = self.run_check()
        self.assertEqual(result.returncode, 2)

    def test_benchmark_tests(self):
        for name, source in (('nodes', 'nodes.py'), ('measure', 'measure_load.py'), ('clock', 'kill/clock.c')):
            (self.root / 'calls').write_text('')
            self.write('bench/' + source, '')
            result, calls = self.run_check()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('python3 -I bench/test_' + name + '.py', calls)

    def test_full_has_all_local_gates(self):
        result, calls = self.run_check('--full')
        self.assertEqual(result.returncode, 0, result.stderr)
        for expected in ('test_check_runner.py', 'test_check_benchmark_paths.py',
                         'python3 -I bench/test_measure.py', 'python3 -I bench/test_nodes.py', 'python3 -I bench/test_clock.py',
                         'check-benchmark-paths.py --range ', 'flags=--cfg madsim seeds=200',
                         'cargo +1.97 check --workspace --all-targets --locked',
                         'cargo deny check', 'licenses.sh', 'cli-reference.sh', 'docs-site.sh',
                         'npm test --silent', 'python-sdk-tests', 'c-sdk-tests', 'c-sdk-body-tests',
                         'd-sdk-body-tests', 'go vet -unsafeptr=false ./internal/gen/...', 'go test ./...',
                         'next-release-suites.sh'):
            self.assertIn(expected, calls)
        # No MoonBit core bundled (MOON_HOME below): listed as not run.
        self.assertNotIn('moonbit-sdk-body-tests', calls)
        self.assertIn('the MoonBit SDK body tests', result.stdout)
        # Everything, the cluster suite over TLS included; the S3 suites and
        # what the gate never covers are listed as not run.
        self.assertIn('nextest run --workspace --locked --no-fail-fast flags=', calls)
        self.assertIn('== not run', result.stdout)
        self.assertIn('the S3 suites', result.stdout)
        self.assertIn('real-bucket soak', result.stdout)
        self.assertIn('the PostgreSQL suites (the connector): --connect', result.stdout)
        self.assertIn("the feed's PostgreSQL target tests, where selected (WASMKEEP_TEST_POSTGRES_URL unset)",
                      result.stdout)
        self.assertIn('languages.sh', calls)
        self.assertNotIn('every language (CHECK_SKIP_LANGS=1)', result.stdout)

    def test_skipping_the_languages_is_listed(self):
        env = dict(self.env)
        env['CHECK_SKIP_LANGS'] = '1'
        result = subprocess.run(['bash', 'scripts/check.sh', '--full'], cwd=self.root, env=env, capture_output=True, text=True)
        calls = (self.root / 'calls').read_text()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('languages.sh', calls)
        self.assertIn('every language (CHECK_SKIP_LANGS=1)', result.stdout)

    def test_sdk_change_runs_only_its_unit_tests(self):
        self.write('sdks/go/kv/kv.go', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('go test ./...', calls)
        self.assertNotIn('python-sdk-tests', calls)
        self.assertNotIn('c-sdk-tests', calls)
        self.assertNotIn('c-sdk-body-tests', calls)
        self.assertNotIn('d-sdk-body-tests', calls)
        self.assertNotIn('moonbit-sdk-body-tests', calls)
        self.assertNotIn('npm test', calls)
        # Examples build on the SDKs, so the Rust suite runs too.
        self.assertIn('nextest run --workspace --locked --no-fail-fast', calls)

    def test_d_sdk_change_runs_its_body_tests(self):
        self.write('sdks/d/wasmkeep.d', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('d-sdk-body-tests', calls)
        self.assertNotIn('c-sdk-tests', calls)
        self.assertNotIn('go test ./...', calls)

    def test_failure_propagates(self):
        for failure in ('check-benchmark-paths.py', 'check-docs.py', 'sync-wit.py --check', 'test_check_runner.py',
                        'cargo clippy', 'cargo clippy -p wasmkeep-sim', 'cargo nextest run',
                        'cargo test -p wasmkeep-sim',
                        'cargo +1.97 check', 'cargo deny check', 'go test', 'npm test'):
            with self.subTest(failure=failure):
                result, _ = self.run_check('--full', fail=failure)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn('selected checks passed', result.stdout)

    def test_missing_nextest_never_falls_back(self):
        self.write('sim/test.rs', '')
        result, calls = self.run_check(fail='cargo nextest --version')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr.count('missing: cargo-nextest'), 1)
        self.assertNotIn('cargo test ', calls)

    def test_system_compiler_target_without_rustup(self):
        self.write('bin/rustup', '#!/bin/sh\nexit 1\n', executable=True)
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, _ = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_missing_target_library_fails(self):
        (self.root / 'target-libs/libcore-test.rlib').unlink()
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr.count('missing: wasm32-wasip2'), 1)
        self.assertNotIn('nextest run', calls)

    def test_missing_base_fails_closed(self):
        self.git('update-ref', '-d', 'refs/remotes/origin/main')
        result, _ = self.run_check()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Cannot determine check base', result.stderr)

    def test_explicit_base(self):
        self.git('update-ref', '-d', 'refs/remotes/origin/main')
        self.env['CHECK_BASE'] = 'HEAD'
        result, _ = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_invalid_shell_fails(self):
        self.write('scripts/bad.sh', 'if\n')
        result, _ = self.run_check()
        self.assertNotEqual(result.returncode, 0)

    def test_doctor_reports_each_missing_prerequisite(self):
        # Commands fail without producing misleading installation side effects.
        for name in ('cargo', 'rustup', 'rustc'):
            self.write('bin/' + name, '#!/bin/sh\nexit 1\n', executable=True)
        (self.bin / 'mdbook').unlink()
        result = subprocess.run(['bash', 'scripts/doctor.sh'], cwd=self.root, env=self.env, text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        for name in ('cargo-nextest', 'wasm32-wasip2', 'Rust 1.97', 'cargo-deny'):
            self.assertEqual(result.stderr.count('missing: ' + name), 1)

    def test_rust_tests_check_typescript_before_compiling(self):
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check(fail='node --input-type=module')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('npm ci --prefix sdks/typescript', result.stderr)
        self.assertNotIn('cargo fmt', calls)
        self.assertNotIn('cargo clippy', calls)
        self.assertNotIn('cargo nextest run', calls)

    def test_full_checks_need_typescript_even_when_language_matrix_is_skipped(self):
        self.env['CHECK_SKIP_LANGS'] = '1'
        result, calls = self.run_check('--full', fail='node --input-type=module')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('npm ci --prefix sdks/typescript', result.stderr)
        self.assertNotIn('cargo clippy', calls)
        self.assertNotIn('cargo nextest run', calls)

    def test_ready_typescript_preflight_runs_before_compiling(self):
        self.write('crates/wasmkeep-server/src/error.rs', '')
        result, calls = self.run_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('node --input-type=module', calls)
        self.assertLess(calls.index('node --input-type=module'), calls.index('cargo clippy'))

    def test_simulation_only_does_not_need_typescript(self):
        self.write('sim/src/lib.rs', '')
        result, calls = self.run_check(fail='node --input-type=module')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('node --input-type=module', calls)

    def test_rust_toolchain_doctor_remains_independent_of_typescript(self):
        self.env['FAIL_MATCH'] = 'node --input-type=module'
        result = subprocess.run(['bash', 'scripts/doctor.sh', '--rust'], cwd=self.root,
                                env=self.env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = (self.root / 'calls').read_text()
        self.assertNotIn('node --input-type=module', calls)

    def test_doctor_asks_for_tinygo_with_pinner(self):
        # TinyGo before 0.45 has no runtime.Pinner, which the Go SDK uses.
        for version, missing in (('0.43.0', 1), ('0.44.1', 1), ('0.45.0', 0), ('0.46.2', 0), ('1.0.0', 0)):
            self.write('bin/tinygo', '#!/bin/sh\necho "tinygo version %s linux/amd64"\n' % version, executable=True)
            result = subprocess.run(['bash', 'scripts/doctor.sh'], cwd=self.root, env=self.env, text=True, capture_output=True)
            self.assertEqual(result.stderr.count('missing: TinyGo 0.45 or newer'), missing, (version, result.stderr))


class LightDocs(unittest.TestCase):
    def test_links_and_private_untracked_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'scripts').mkdir()
            (root / 'docs').mkdir()
            for name in ('check-docs.py', 'check-benchmark-paths.py'):
                shutil.copy2(SCRIPTS / name, root / 'scripts' / name)
            (root / 'docs/SUMMARY.md').write_text('[Page](page.md)\n')
            page = root / 'docs/page.md'
            for text, expected in (('OK\n', 0), ('[bad](missing.md)\n', 1),
                                   ('Private: /home/example/private\n', 1)):
                page.write_text(text)
                result = subprocess.run([sys.executable, '-I', str(root / 'scripts/check-docs.py'), 'docs/page.md'], capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertNotIn('/home/example/private', result.stderr)


if __name__ == '__main__':
    unittest.main()
