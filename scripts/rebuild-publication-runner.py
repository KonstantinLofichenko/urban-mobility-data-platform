#!/usr/bin/env python3
"""Rebuild the local runner, update its immutable pin, and refresh only the idle scheduler."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
IMAGE_ID = re.compile(r'sha256:[0-9a-f]{64}')

# Read Airflow's database without relying on CLI table formatting or printing secrets.
AIRFLOW_STATE = '''
import json, os
from sqlalchemy import select, func, text
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.utils.session import create_session
name = 'yellow_taxi_monthly_pipeline'
with create_session() as session:
    session.execute(text('SET TRANSACTION READ ONLY'))
    dag = session.scalar(select(DagModel).where(DagModel.dag_id == name))
    if dag is None:
        raise RuntimeError('Monthly DAG is not registered')
    runs = session.scalar(select(func.count()).select_from(DagRun).where(
        DagRun.dag_id == name, DagRun.state.in_(['queued', 'running'])))
    tasks = session.scalar(select(func.count()).select_from(TaskInstance).where(
        TaskInstance.dag_id == name,
        TaskInstance.state.in_(['scheduled', 'queued', 'running', 'restarting',
                               'deferred', 'up_for_retry', 'up_for_reschedule'])))
    print(json.dumps(dict(paused=dag.is_paused, active_runs=runs, active_tasks=tasks,
                          image=os.environ.get('PUBLICATION_RUNNER_IMAGE', ''))))
'''

VERIFY_IMAGE = '''
import os, sys
import docker
pin = os.environ['PUBLICATION_RUNNER_IMAGE']
assert pin == sys.argv[1], 'Scheduler still references a different runner image'
client = docker.from_env()
try:
    assert client.images.get(pin).id == pin, 'Pinned runner image is unavailable'
finally:
    client.close()
print(pin)
'''


def capture(args):
    return subprocess.run(args, check=True, text=True, capture_output=True).stdout.strip()


def run(args):
    subprocess.run(args, check=True)


def scheduler_command(compose, code):
    return compose + ['--profile', 'orchestration', 'exec', '-T',
                      'airflow-scheduler', 'python', '-c', code]


def require_idle(compose):
    state = json.loads(capture(scheduler_command(compose, AIRFLOW_STATE)))
    if not state['paused'] or state['active_runs'] or state['active_tasks']:
        raise RuntimeError('Pause the monthly DAG and finish/reconcile all queued or active runs/tasks first.')
    # Also catch orphan task children and manually launched publication runners.
    for label in ('mobility.pipeline=yellow_taxi_monthly_pipeline',
                  'com.docker.compose.service=publication-runner'):
        if capture(['docker', 'ps', '-q', '--filter', 'label=' + label]):
            raise RuntimeError('A publication-runner container is active; stop/reconcile it before rebuilding.')
    return state


def replace_pin(text, image):
    if IMAGE_ID.fullmatch(image) is None:
        raise RuntimeError('Docker returned an invalid immutable image ID.')
    # Limit the edit to airflow-scheduler, preserving other services and local edits.
    service = re.search(r'(?ms)^  airflow-scheduler:\n.*?(?=^  [A-Za-z0-9_-]+:|\Z)', text)
    if service is None:
        raise RuntimeError('Cannot find airflow-scheduler in compose.yaml.')
    pattern = re.compile(r'''(?m)^(      PUBLICATION_RUNNER_IMAGE:[ \t]*)(['"]?)(sha256:[0-9a-f]{64})\2([ \t]*(?:\#.*)?)$''')
    block, matches = pattern.subn(lambda m: m[1] + m[2] + image + m[2] + m[4], service[0])
    if matches != 1:
        raise RuntimeError('Expected exactly one immutable PUBLICATION_RUNNER_IMAGE pin in airflow-scheduler.')
    return text[:service.start()] + block + text[service.end():]


def atomic_write(path, text):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, prefix='.runner-pin-',
                                         encoding='utf-8', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, path.stat().st_mode & 0o777)
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def rebuild(root):
    os.chdir(root)
    os.environ['PWD'] = str(root)  # Existing scheduler bind mounts use Compose's PWD.
    path = root / 'compose.yaml'
    compose = ['docker', 'compose', '-f', str(path)]
    publication = compose + ['-f', str(root / 'infra/publication/compose.runtime.yaml'),
                             '--profile', 'publication']
    before = path.read_text()
    replace_pin(before, 'sha256:' + '0' * 64)  # Validate the edit location before building.
    require_idle(compose)
    run(publication + ['config', '--quiet'])
    config = json.loads(capture(publication + ['config', '--format', 'json']))
    service = config['services']['publication-runner']
    tag = service.get('image') or config['name'] + '-publication-runner:latest'

    print('Building only publication-runner (no forced base-image pull)...', flush=True)
    run(publication + ['build', '--pull=false', 'publication-runner'])
    image = capture(['docker', 'image', 'inspect', tag, '--format', '{{.Id}}'])
    if IMAGE_ID.fullmatch(image) is None:
        raise RuntimeError('Cannot resolve the built runner to a local immutable image ID.')

    # A long build must not invalidate the original idle check or overwrite new edits.
    require_idle(compose)
    if path.read_text() != before:
        raise RuntimeError('compose.yaml changed during the build; rerun to preserve those edits.')
    updated = replace_pin(before, image)
    if updated != before:
        atomic_write(path, updated)
    run(compose + ['--profile', 'orchestration', 'config', '--quiet'])
    state = require_idle(compose)  # Last check immediately before any recreation.
    if state['image'] != image:
        run(compose + ['--profile', 'orchestration', 'up', '-d', '--no-deps',
                       '--no-build', '--pull', 'never', '--force-recreate',
                       '--wait', '--wait-timeout', '60', 'airflow-scheduler'])
    else:
        print('Scheduler already uses the rebuilt image; recreation is unnecessary.', flush=True)
    verified = capture(scheduler_command(compose, VERIFY_IMAGE) + [image])
    if verified != image:
        raise RuntimeError('Scheduler image verification returned an unexpected result.')
    require_idle(compose)
    print('Verified scheduler runner image: ' + image, flush=True)
    print('DAG remains paused. No pipeline was triggered.', flush=True)
    return image


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    # Serialize this helper locally without depending on the Linux-only flock CLI.
    key = hashlib.sha256(str(ROOT).encode()).hexdigest()[:20]
    lock_path = Path(tempfile.gettempdir()) / ('mobility-runner-rebuild-' + key + '.lock')
    try:
        with lock_path.open('a+') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError('Another runner rebuild is already in progress.') from None
            rebuild(ROOT)
        return 0
    except subprocess.CalledProcessError as exc:
        # Captured config/inspection output can contain private values; never dump it.
        print(f'Docker/Compose command failed (exit {exc.returncode}). Check service availability and local build prerequisites. '
              'If the pin was updated, it is retained; rerun this command once the problem is resolved.', file=sys.stderr)
        return 1
    except (RuntimeError, OSError, ValueError, KeyError) as exc:
        print('Runner rebuild stopped: ' + str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
