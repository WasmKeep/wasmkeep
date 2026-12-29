"""Run the composite step with a local installer and CLI. No GitHub or bucket."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]
ACTION = ROOT / '.github/actions/deploy/action.yml'
PAGE = ROOT / 'docs/deploy/from-github.md'
CREDENTIAL = 'private-test-credential'


class Deploy(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        action = self.root / 'pinned/.github/actions/deploy'
        action.mkdir(parents=True)
        installer = self.root / 'pinned/scripts/install.sh'
        installer.parent.mkdir()
        installer.write_text("""set -eu
test -z "${AWS_SECRET_ACCESS_KEY:-}${AWS_WEB_IDENTITY_TOKEN_FILE:-}${ACTIONS_ID_TOKEN_REQUEST_TOKEN:-}"
printf '%s\\n' "$@" >> install
test "$4" = --dir
if [ -n "${INSTALL_ERROR:-}" ]; then exit 19; fi
cp fake "$5/wasmkeep"
""")
        cli = self.root / 'fake'
        cli.write_text("""#!/bin/sh
set -eu
test "$AWS_SECRET_ACCESS_KEY" = private-test-credential
printf '%s\\n' "$@" >> deploy
printf '%s' "${SAYS:-}" >&2
printf '%s\\n' "$REPLY"
exit "$STATUS"
""")
        cli.chmod(0o755)
        spy = self.root / 'id'
        spy.write_text('#!/bin/sh\ntouch executed\n')
        spy.chmod(0o755)
        self.env = dict(PATH=f"{self.root}:{os.environ['PATH']}", RUNNER_TEMP=tmp.name,
                        GITHUB_ACTION_PATH=str(action), GITHUB_OUTPUT=str(self.root / 'output'),
                        GITHUB_EVENT_NAME='push', GITHUB_RUN_ID='42', FORK='false',
                        VERSION='1.2.3', APP='acme/shop', BUCKET='s3://example/prod',
                        PROJECT='out/shop app/wasmkeep.toml', YES='false',
                        AWS_SECRET_ACCESS_KEY=CREDENTIAL, STATUS='0',
                        AWS_WEB_IDENTITY_TOKEN_FILE='token', ACTIONS_ID_TOKEN_REQUEST_TOKEN='token')
        self.reply = dict(app='acme/shop', version='abcd0123abcd0123', seq=7,
                          request_id='0123456789abcdef', result='deployed')

    def step(self, **env):
        action = ACTION.read_text()
        script = textwrap.dedent(action.split('      run: |\n')[1])
        self.assertNotIn('${{', script)
        for name in ('version', 'app', 'bucket', 'project', 'yes'):
            self.assertIn(name.upper() + ': ${{ inputs.' + name + ' }}', action)
        ran = subprocess.run(['bash', '-eo', 'pipefail', '-c', script], cwd=self.root,
                             env={**self.env, 'REPLY': json.dumps(self.reply), **env},
                             text=True, capture_output=True)
        self.assertNotIn(CREDENTIAL, ran.stdout + ran.stderr)
        self.assertFalse((self.root / 'executed').exists())
        return ran

    def check_call(self, yes):
        ran = self.step(YES=yes)
        self.assertEqual(ran.returncode, 0, ran.stderr)
        install = (self.root / 'install').read_text().splitlines()
        self.assertEqual(install[:4], ['--version', '1.2.3', '--require-signature', '--dir'])
        self.assertEqual(len(install), 5)
        args = ['deploy', '--project', self.env['PROJECT'], '--app', 'acme/shop', '--bucket',
                's3://example/prod', '--no-build', '--confined', '--json', '--operator', 'gh-42']
        self.assertEqual((self.root / 'deploy').read_text().splitlines(),
                         args + (['--yes'] if yes == 'true' else []))
        self.assertEqual(dict(line.split('=', 1) for line in (self.root / 'output').read_text().splitlines()),
                         {k: str(v) for k, v in self.reply.items() if k != 'app'})

    def test_deploy(self):
        self.check_call('false')

    def test_yes(self):
        self.check_call('true')

    def test_inputs(self):
        for key in ('VERSION', 'APP', 'BUCKET', 'PROJECT', 'YES'):
            for attack in ('"; echo x', '$(id)', '\nnext'):
                with self.subTest(key=key, attack=attack):
                    ran = self.step(**{key: self.env[key] + attack})
                    self.assertNotEqual(ran.returncode, 0)
                    self.assertNotIn('x\n', ran.stdout)
        for key, bad in [('VERSION', 'latest'), ('APP', 'wrong'), ('BUCKET', 's3://'),
                         ('BUCKET', 's3://example/../prod'), ('PROJECT', '../other')]:
            self.assertNotEqual(self.step(**{key: bad}).returncode, 0)
        self.assertFalse((self.root / 'install').exists())

    def test_event(self):
        for env in [dict(GITHUB_EVENT_NAME='pull_request'), dict(GITHUB_EVENT_NAME='fork'),
                    dict(FORK='true'), dict(SOURCE_FORK='true')]:
            ran = self.step(**env)
            self.assertNotEqual(ran.returncode, 0)
            self.assertIn('credentials', ran.stderr)
        self.assertFalse((self.root / 'install').exists())

    def test_a_run_started_by_a_pull_request_is_refused(self):
        # Also pull_request_target, whose run has the rights of the base.
        self.assertIn("startsWith(github.event.workflow_run.event, 'pull_request')",
                      (ROOT / '.github/actions/deploy/action.yml').read_text())

    def test_installer_failure_stops_before_deploy(self):
        self.assertEqual(self.step(INSTALL_ERROR='missing cosign').returncode, 19)
        self.assertFalse((self.root / 'deploy').exists())

    def test_refusal_before_an_intent(self):
        self.reply.update(result='refused', version=None, seq=None, request_id=None)
        self.assertEqual(self.step(STATUS='1').returncode, 1)
        self.assertEqual((self.root / 'output').read_text().splitlines(),
                         ['version=', 'seq=', 'request_id=', 'result=refused'])

    def test_failure_preserves_result_and_does_not_retry(self):
        self.reply['result'] = 'uncertain'
        ran = self.step(STATUS='17')
        self.assertEqual(ran.returncode, 17, ran.stderr)
        self.assertIn('result=uncertain\n', (self.root / 'output').read_text())
        self.assertEqual((self.root / 'deploy').read_text().splitlines().count('deploy'), 1)

    def test_output_cannot_add_another_key(self):
        self.reply['version'] += '\nextra=value'
        self.unreadable(self.step())

    def unreadable(self, ran):
        self.assertNotEqual(ran.returncode, 0)
        self.assertIn('check app changes', ran.stderr)
        self.assertEqual((self.root / 'output').read_text().splitlines(),
                         ['version=', 'seq=', 'request_id=', 'result=uncertain'])
        (self.root / 'output').unlink()

    def test_a_deploy_that_leaves_no_result_is_uncertain(self):
        for status in ('0', '137'):
            for reply in ('', '{"app":', '[]', '{}', json.dumps(dict(self.reply, result=None))):
                with self.subTest(status=status, reply=reply):
                    self.unreadable(self.step(STATUS=status, REPLY=reply))

    def test_what_the_deploy_says_is_no_command_of_the_runner(self):
        said = 'opening \n::add-mask::acme\n::error::no'
        ran = self.step(SAYS=said, STATUS='1')
        token = re.match(r'::stop-commands::([0-9a-f]{32})\n', ran.stdout).group(1)
        inside, after = ran.stdout.split('\n::' + token + '::\n')
        self.assertIn(said, inside)
        self.assertNotIn('::', after)
        self.assertNotIn('::', ran.stderr)

    def test_a_release_without_the_flags_is_refused(self):
        self.assertIn('0.28.0', self.step(VERSION='0.27.9').stderr)
        self.assertFalse((self.root / 'install').exists())
        self.assertEqual(self.step(VERSION='0.28.0').returncode, 0)

    def test_example(self):
        workflow = PAGE.read_text().split('```yaml\n')[1].split('```')[0]
        pins = '\n'.join(p.read_text() for p in (ROOT / '.github/workflows').glob('*.yml'))
        for ref in re.findall(r'uses: (\S+)', workflow):
            if not ref.startswith('WasmKeep/'):
                self.assertRegex(ref, r'@[0-9a-f]{40}$')
                self.assertIn('uses: ' + ref, pins)
        if shutil.which('actionlint'):
            subprocess.run(['actionlint', '-'], input=workflow, text=True, check=True)


if __name__ == '__main__':
    unittest.main()
