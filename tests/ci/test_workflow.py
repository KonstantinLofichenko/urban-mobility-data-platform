"""Small security/configuration checks for the hosted workflow and build context."""
from pathlib import Path
import re

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_workflow_triggers_permissions_and_pins():
    workflow = yaml.load((ROOT / '.github/workflows/ci.yml').read_text(), Loader=yaml.BaseLoader)
    assert workflow['permissions'] == {'contents': 'read'}
    assert set(workflow['on']) == {'pull_request', 'push', 'workflow_dispatch'}
    assert workflow['on']['pull_request']['branches'] == ['main']
    assert 'main' in workflow['on']['push']['branches']
    assert workflow['concurrency']['cancel-in-progress'] == 'true'
    for job in workflow['jobs'].values():
        assert job['runs-on'] == 'ubuntu-24.04'
        assert int(job['timeout-minutes']) <= 15
        for step in job['steps']:
            if 'uses' in step:
                assert re.fullmatch(r'actions/(checkout|setup-python)@[0-9a-f]{40}', step['uses'])
            if step.get('uses', '').startswith('actions/checkout@'):
                assert step['with']['persist-credentials'] == 'false'
    text = (ROOT / '.github/workflows/ci.yml').read_text()
    assert 'secrets.' not in text
    assert 'docker push' not in text
    assert 'self-hosted' not in text


def test_build_context_is_a_dependency_only_allowlist():
    lines = [line.strip() for line in (ROOT / '.dockerignore').read_text().splitlines()
             if line.strip() and not line.startswith('#')]
    assert lines == ['*', '!requirements.txt', '!infra/', 'infra/*',
                     '!infra/publication/', 'infra/publication/*', '!infra/publication/Dockerfile']
    dockerfile = (ROOT / 'infra/publication/Dockerfile').read_text().splitlines()
    copies = [line for line in dockerfile if line.startswith(('COPY ', 'ADD '))]
    assert copies == ['COPY requirements.txt /tmp/requirements.txt']


def test_offline_profile_and_no_socket_dag_checks():
    profile = yaml.safe_load((ROOT / 'ci/dbt-profile.yml').read_text())['urban_mobility']['outputs']['dev']
    assert profile['host'] == '127.0.0.1' and profile['port'] == 1
    assert profile['user'] == profile['password'] == 'ci_offline'
    workflow = yaml.load((ROOT / '.github/workflows/ci.yml').read_text(), Loader=yaml.BaseLoader)
    command = workflow['jobs']['airflow']['steps'][-1]['run']
    assert '--network none' in command and 'docker.sock' not in command
    assert 'test_monthly_dag.py' in command
