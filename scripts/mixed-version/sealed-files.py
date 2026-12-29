"""What a released `wasmkeep` does with an app whose files a later one encrypted
(ADR 0063, section 4): nothing of that is written by a release yet, so the bucket is
made here, by hand, with the known files.

    scripts/mixed-version/sealed-files.py --old BIN --endpoint http://127.0.0.1:5055 \\
        --bucket NAME --guest counter.wasm --work DIR

The app is made, run and encrypted by the old release itself. Then, one after the other:

1. `backup create`, `verify` and `restore` carry sealed files as they are;
2. `state-keys/current` with a field more: the old release refuses the app, whichever
   way it meets it. One command writes the line again, on purpose, and loses the field;
3. the same with the app's upgrade floor raised first, as the later release has to:
   that command refuses too, and a node says which release to install.

Prints `STEP`, `PASS`, `FAIL`, `NOTE` and `SAYS` (what an operator reads) and `END`.
Standard library only; the store is a test server (moto) with the keys `test`.
"""
import argparse
import hashlib
import hmac
import os
import pathlib
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
KNOWN = ROOT / 'crates/wasmkeep-server/src/sealed_known_files.txt'
APP = 'acme/shop'
failed = 0


def say(kind, text):
    global failed
    failed += kind == 'FAIL'
    print(kind, text, flush=True)


def check(what, held, more=''):
    say('PASS' if held else 'FAIL', what if held else f'{what}: {more}')


class Store:
    """An S3 bucket, asked with signed requests (Signature Version 4) of the test keys."""

    def __init__(self, endpoint, bucket):
        self.host, self.bucket = endpoint.removeprefix('http://'), bucket

    def ask(self, method, key='', body=b'', kind=None, query=()):
        path = urllib.parse.quote(f'/{self.bucket}' + (f'/{key}' if key else ''), safe='/~')
        query = '&'.join(f'{urllib.parse.quote(k, safe="")}={urllib.parse.quote(v, safe="~")}'
                         for k, v in sorted(query))
        now = time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())
        digest = hashlib.sha256(body).hexdigest()
        headers = {'host': self.host, 'x-amz-content-sha256': digest, 'x-amz-date': now}
        names = ';'.join(headers)
        text = '\n'.join([method, path, query, *(f'{k}:{v}' for k, v in headers.items()), '',
                          names, digest])
        scope = f'{now[:8]}/us-east-1/s3/aws4_request'
        text = '\n'.join(['AWS4-HMAC-SHA256', now, scope,
                          hashlib.sha256(text.encode()).hexdigest()])
        signing = b'AWS4test'
        for part in scope.split('/'):
            signing = hmac.digest(signing, part.encode(), 'sha256')
        signature = hmac.digest(signing, text.encode(), 'sha256').hex()
        headers['authorization'] = (f'AWS4-HMAC-SHA256 Credential=test/{scope}, '
                                    f'SignedHeaders={names}, Signature={signature}')
        if kind:
            headers['content-type'] = kind
        url = f'http://{self.host}{path}' + (f'?{query}' if query else '')
        request = urllib.request.Request(url, body or None, headers, method=method)
        try:
            with urllib.request.urlopen(request) as answer:
                return answer.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            raise

    def get(self, key):
        return self.ask('GET', key)

    def put(self, key, body):
        self.ask('PUT', key, body, 'application/octet-stream')

    def delete(self, key):
        self.ask('DELETE', key)

    def list(self, prefix):
        out, token = {}, ''
        while True:
            query = [('list-type', '2'), ('prefix', prefix)]
            if token:
                query.append(('continuation-token', token))
            tree = ET.fromstring(self.ask('GET', query=query))
            ns = tree.tag[:tree.tag.index('}') + 1]
            for one in tree.iter(f'{ns}Contents'):
                out[one.find(f'{ns}Key').text] = one.find(f'{ns}ETag').text
            token = tree.findtext(f'{ns}NextContinuationToken') or ''
            if not token:
                return out


def known_files():
    """The known files of the app `acme/shop` whose bytes are in the text, but for those with
    a key that no app can use today."""
    found = {}
    for block in KNOWN.read_text('utf-8').split('\n\n'):
        lines = [l.split(' ', 1) for l in block.splitlines() if l and not l.startswith('#')]
        known = dict(lines)
        if known.get('app') == 'shop' and 'sealed' in known \
                and re.fullmatch(r'[A-Za-z0-9._~/-]+', known['key']):
            found[known['key'].removeprefix('blobs/')] = bytes.fromhex(known['sealed'])
    return found


class Old:
    def __init__(self, args, work, store):
        self.bin, self.work, self.guest = args.old, work, args.guest
        self.path = '/actor/counter/alice' + ('/durable' if args.test_actor else '')
        self.port = args.port
        self.new = args.new
        self.base = f'sealed-files-{os.getpid()}'
        self.live = f's3://{args.bucket}/{self.base}/live'
        self.archive = f's3://{args.bucket}/{self.base}/archive'
        self.key = str(work / 'secrets.key')
        self.copy = str(work / 'copy.key')
        self.store = store
        self.env = dict(
            os.environ, AWS_ACCESS_KEY_ID='test', AWS_SECRET_ACCESS_KEY='test',
            AWS_REGION='us-east-1', AWS_ENDPOINT=args.endpoint, AWS_ALLOW_HTTP='true',
            RUST_LOG='info', TMPDIR=str(work), WASMKEEP_OPERATOR='test')
        self.node = None

    def at(self, tail):
        return f'{self.base}/live/{tail}'

    def run(self, *args, timeout=120, binary=None):
        """The exit code, and all that was said."""
        out = subprocess.run([binary or self.bin, *args], env=self.env, text=True, timeout=timeout,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return out.returncode, re.sub(r'\x1b\[[0-9;]*m', '', out.stdout)

    def must(self, *args, **more):
        code, text = self.run(*args, **more)
        if code != 0:
            say('FAIL', f'{" ".join(args[:2])}: exit {code}: {text}')
            sys.exit(1)
        return text

    def start(self, name):
        self.log = self.work / f'{name}.log'
        for d in ('data', 'cache'):
            (self.work / d).mkdir(mode=0o700, exist_ok=True)
        port = self.port or 18080 + os.getpid() % 1000
        self.http = f'http://127.0.0.1:{port}'
        self.node = subprocess.Popen(
            [self.bin, 'serve', '--app', APP, '--bucket', self.live, '--node-id', 'a',
             '--listen', f'127.0.0.1:{port}', '--advertise', self.http,
             '--cluster-listen', f'127.0.0.1:{port + 1}',
             '--cluster-advertise', f'https://127.0.0.1:{port + 1}',
             '--data-dir', self.work / 'data', '--cache-dir', self.work / 'cache',
             '--secrets-key', self.key],
            env=self.env, stdout=open(self.log, 'w'), stderr=subprocess.STDOUT)

    def ask(self, method='POST'):
        try:
            request = urllib.request.Request(self.http + self.path, b'' if method == 'POST' else None,
                                             method=method)
            with urllib.request.urlopen(request, timeout=30) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
        except OSError as e:
            return 0, str(e)

    def until(self, what, held, limit=90):
        end = time.time() + limit
        while time.time() < end:
            if held():
                return True
            time.sleep(0.3)
        say('FAIL', f'{what}: not in {limit} s; the node says:\n{self.said()[-3000:]}')
        return False

    def said(self):
        return re.sub(r'\x1b\[[0-9;]*m', '', self.log.read_text())

    def stop(self):
        if self.node and self.node.poll() is None:
            self.node.send_signal(signal.SIGTERM)
            self.node.wait(60)
        self.node = None

    def state(self):
        """What must not change while the old release refuses: all but its own marks."""
        ours = self.at('')
        own = ('nodes/', 'usage/', 'changes/', 'control/')
        return {k: v for k, v in self.store.list(ours).items()
                if not k.removeprefix(ours).startswith(own)}


def last_words(text, lines=6):
    kept = [l for l in text.splitlines() if l.strip()][-lines:]
    for line in kept:
        say('SAYS', line)


def main():
    parser = argparse.ArgumentParser()
    for name in ('old', 'endpoint', 'bucket', 'guest', 'work'):
        parser.add_argument(f'--{name}', required=True)
    parser.add_argument('--new', help='also check the archive with this binary')
    parser.add_argument('--test-actor', action='store_true', help="use the test actor's durable counter")
    parser.add_argument('--port', type=int, help='first of two ports on localhost')
    args = parser.parse_args()
    work = pathlib.Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    store = Store(args.endpoint, args.bucket)
    old = Old(args, work, store)
    say('NOTE', old.must('--version').strip())
    try:
        drive(old, store)
    finally:
        old.stop()
    say('END', f'{failed} failed')
    return 1 if failed else 0


def drive(old, store):
    files = known_files()
    keys = ['--secrets-key', old.key]
    app = ['--bucket', old.live, '--app', APP]

    say('STEP', 'an app of the old release, encrypted by it')
    old.must('secrets', 'new-key', '--out', old.key)
    pathlib.Path(old.copy).write_bytes(pathlib.Path(old.key).read_bytes())
    os.chmod(old.copy, 0o600)
    old.must('deploy', *app, '--actor', f'counter={old.guest}')
    old.must('app', 'format', *app, '--enable')
    old.start('first')
    old.until('the app answers', lambda: old.ask()[0] == 200)
    # Once the node has said that it can.
    encrypt = ['state', 'seal', *app, *keys, '--key-is-backed-up', old.copy,
               '--backups-are-upgraded', '--files-stay-plain', '--yes']
    end = time.time() + 90
    while (tried := old.run(*encrypt))[0] != 0:
        if time.time() > end:
            say('FAIL', f'state seal: exit {tried[0]}: {tried[1]}')
            sys.exit(1)
        time.sleep(3)
    old.ask()
    time.sleep(3)  # Its write reaches the bucket, and so the backup.

    say('STEP', '1: a backup of the old release, over sealed files')
    # Of an app that was never recreated nor restored (ADR 0030, section 2).
    epoch = hashlib.sha256(b'\0').hexdigest()[:16]
    for rel, sealed in files.items():
        store.put(old.at(f'state/{APP}/blobs/{epoch}/{rel}'), sealed)
    if old.run('app', 'files', '--help')[0] == 0:
        text = old.must('app', 'files', *app)
        check('`app files` counts them by their first bytes',
              f'{APP}: {len(files)} files' in text and f'a zero: {len(files)}' in text, text)
    archive = ['--from', old.archive]
    old.must('backup', 'create', '--bucket', old.live, '--to', old.archive, '--app', APP, *keys)
    code, text = old.run('backup', 'verify', *archive, *keys)
    check('`backup verify` finds the run whole', code == 0, text)
    if old.new:
        code, text = old.run('backup', 'verify', *archive, *keys, binary=old.new)
        check('the new CLI reads the released run and its digests', code == 0, text)
        # The known files have their own keys, none of them this app's. Its files are
        # not encrypted, so to it they are files in the clear that begin as an encrypted
        # one does (ADR 0063: by how the app stands, not by what a file looks like).
        code, text = old.run('backup', 'verify', *archive, *keys, '--deep', binary=old.new)
        check('the new CLI takes files that only look encrypted as they are, each by its digest',
              code == 0 and f'content of {len(files)} files checked' in text
              and 'Opened 0 sealed files' in text, text)
    old.stop()
    for rel in files:
        store.delete(old.at(f'state/{APP}/blobs/{epoch}/{rel}'))
    code, text = old.run('backup', 'restore', *archive, *app, *keys, '--in-place', timeout=300)
    check('`backup restore --in-place` ends', code == 0, text)
    back = {}
    for key in store.list(old.at(f'state/{APP}/blobs/')):
        its_epoch, _, rel = key.removeprefix(old.at(f'state/{APP}/blobs/')).partition('/')
        back[rel] = (its_epoch, store.get(key))
    front = {rel: body for rel, body in files.items() if rel.startswith('_front/')}
    check('the front\'s sealed files are back, the same bytes under another epoch',
          front and all(back.get(r, ('', b''))[1] == b and back[r][0] != epoch
                        for r, b in front.items()), sorted(back))
    others = sorted(set(files) - set(front) - set(back))
    say('NOTE', f'files of no actor in the backup are left out, as for plain ones: {others}')
    old.start('restored')
    old.until('the restored app answers', lambda: old.ask()[0] == 200)
    count = int(old.ask()[1])
    check('its actor went on from the backup', count > 2, count)

    line_at, floor_at = (old.at(f'formats/{APP}/{n}') for n in ('state-keys/current', 'floor'))
    line, floor = store.get(line_at), store.get(floor_at)
    say('NOTE', f'the line: {line!r}; the floor: {floor!r}')
    words = line.decode().rstrip('\n').rsplit(' ', 1)
    more = f'{words[0]} files=sealed {words[1]}\n'.encode()

    say('STEP', '2: the line has a field more, and the floor is as it was')
    store.put(line_at, more)
    refuses(old, store, line_at, more, keys, app, later=False)
    say('STEP', '3: the floor of a later release too')
    store.put(floor_at, re.sub(rb'\n\d+\.\d+\n', b'\n0.99\n', floor))
    refuses(old, store, line_at, more, keys, app, later=True)

    say('STEP', 'the way back: the line as it was')
    store.put(floor_at, floor)
    store.put(line_at, line)
    if old.node is None or old.node.poll() is not None:
        old.start('back')
    old.until('the app is served again', lambda: old.ask()[0] == 200)
    check('no write was lost', int(old.ask()[1]) > count)


def refuses(old, store, line_at, line, keys, app, later):
    """`later`: the app's floor is that of a later release."""
    if old.node is not None:
        held = old.until('the node that runs refuses the app', lambda: old.ask()[0] == 503, 120)
        check('a node that runs hands its actors over and answers 503', held)
        end = time.time() + 30
        while True:
            status = old.run('cluster', 'status', '--bucket', old.live)[1]
            why = [l for l in status.splitlines() if 'warning' in l and f'refuses {APP}' in l]
            if why or time.time() > end:
                break
            time.sleep(1)
        check('`cluster status` says why', why, status)
        last_words('\n'.join(why), 4)
        said = [l for l in old.said().splitlines() if 'corrupt' in l]
        check('and so does the log of the node', said, old.said()[-2000:])
        last_words('\n'.join(said), 2)
        old.stop()
    before = old.state()
    old.start('again')
    # Past the 15 s in which a node looks whether another runs under its id.
    end = time.time() + 40
    while time.time() < end and old.node.poll() is None and old.ask()[0] == 0:
        time.sleep(1)
    ended = old.node.poll()
    answered = old.ask()
    said = old.said()
    check('a node that starts does not serve the app', answered[0] != 200, answered)
    say('NOTE', f'it {"ended with " + str(ended) if ended is not None else "runs"}, and answers '
                f'{answered[0]} {answered[1].strip()!r}')
    last_words('\n'.join(l for l in said.splitlines()
                         if ' ERROR' in l or 'Error' in l or 'corrupt' in l), 4)
    old.stop()
    seal = ['state', 'seal', *app, *keys]
    for what, command in [
        ('state status', ['state', 'status', *app, *keys]),
        ('backup create', ['backup', 'create', '--bucket', old.live, '--to', old.archive,
                           '--app', APP, *keys]),
        ('backup restore --in-place', ['backup', 'restore', '--from', old.archive, *app, *keys,
                                       '--in-place']),
        ('cluster verify', ['cluster', 'verify', *app, *keys]),
        ('state rotate-key', ['state', 'rotate-key', *app, *keys, '--yes']),
        ('state seal --finish', [*seal, '--finish']),
        ('state seal --rewrite-current', [*seal, '--rewrite-current', '--oldest', '0', '--yes']),
        ('deploy', ['deploy', *app, '--actor', f'counter={old.guest}']),
    ]:
        code, text = old.run(*command)
        now = old.state()
        changed = sorted(k for k in before.keys() | now.keys() if before.get(k) != now.get(k))
        if what == 'deploy':
            # It does not look at the state; what it may say is noted.
            say('NOTE', f'`deploy` exits {code}')
        elif what.endswith('--rewrite-current') and not later:
            # Which is why the later release raises the floor before it writes the line.
            check('without a later floor `state seal --rewrite-current` writes the line, and '
                  'the field is lost', code == 0 and b'files' not in store.get(line_at), text)
        else:
            asked_wrong = 'Usage:' in text
            check(f'`{what}` refuses', code != 0 and not asked_wrong, text)
            check(f'`{what}` changes nothing', not changed, changed)
        last_words(text, 3)
        store.put(line_at, line)
        before = old.state()


if __name__ == '__main__':
    sys.exit(main())
