"""The jobs of a CI run that came near their time limit.

CI calls it at the end of each full run. By hand, in the repository, with the run's
number (it reads the jobs from its input):

    gh api --paginate --slurp "repos/{owner}/{repo}/actions/runs/RUN/jobs?per_page=100" | python3 -I scripts/job-times.py

A limit is there for a job that hangs. It should be about twice what the job
takes, so that a slow runner costs nothing: a job past two thirds of its limit is
named here, as a warning and in the run's summary, before the day it is stopped.
Reads the limits from .github/workflows/ci.yml. It never fails a run.
"""
import datetime
import json
import os
import pathlib
import re
import sys

WORKFLOW = pathlib.Path(__file__).resolve().parent.parent / '.github/workflows/ci.yml'


def limits(text):
    """Each job's name, as a pattern (a matrix fills parts of it in), and minutes."""
    found = []
    for job in re.split(r'\n(?=  [a-z0-9-]+:\n)', text[text.index('\njobs:\n'):])[1:]:
        name = re.search(r'^    name: (.+)$', job, re.M)
        limit = re.search(r'^    timeout-minutes: (\d+)$', job, re.M)
        if name and limit:
            parts = re.split(r'\$\{\{.*?\}\}', name[1])
            found.append((re.compile('.+'.join(map(re.escape, parts))), int(limit[1])))
    return found


def minutes(job):
    if not job.get('started_at') or not job.get('completed_at') or job['conclusion'] == 'skipped':
        return None
    start, end = (datetime.datetime.fromisoformat(job[k].replace('Z', '+00:00')) for k in ('started_at', 'completed_at'))
    return (end - start).total_seconds() / 60


def near(jobs, text):
    """The jobs past two thirds of their limit: (name, minutes, limit)."""
    known, found = limits(text), []
    for job in jobs:
        took = minutes(job)
        limit = next((m for pattern, m in known if pattern.fullmatch(job['name'])), None)
        if took is not None and limit and took * 3 > limit * 2:
            found.append((job['name'], took, limit))
    return sorted(found, key=lambda j: -j[1] / j[2])


def main():
    if sys.stdin.isatty() or len(sys.argv) > 1:
        sys.exit(__doc__)
    jobs = [job for page in json.load(sys.stdin) for job in page['jobs']]
    found = near(jobs, WORKFLOW.read_text(encoding='utf-8'))
    lines = [f'{name}: {took:.0f} of its {limit} minutes' for name, took, limit in found]
    for line in lines:
        print(f'::warning title=Near its time limit::{line}. Divide it, or give it twice what it takes.')
    longest = max((minutes(j) or 0, j['name']) for j in jobs)
    summary = ['### Time', '', f'The longest job: {longest[1]}, {longest[0]:.0f} minutes.',
               'Past two thirds of their limit:' if lines else 'No job is past two thirds of its limit.', '', *(f'- {line}' for line in lines)]
    print('\n'.join(summary))
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8') as f:
            f.write('\n'.join(summary) + '\n')


if __name__ == '__main__':
    main()
