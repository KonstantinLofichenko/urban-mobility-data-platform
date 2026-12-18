"""Inspect the dependency-only runner; never invoke publication_runtime or a service."""
import json
import subprocess
import sys


def check(image):
    info = json.loads(subprocess.check_output(['docker', 'image', 'inspect', image]))[0]
    config = info['Config']
    assert config['Entrypoint'] == ['python', '-m', 'src.publication_runtime']
    assert config['Cmd'] == ['status']
    for value in config['Env']:
        name = value.split('=', 1)[0].upper()
        assert not any(word in name for word in ('PASSWORD', 'SECRET', 'TOKEN', 'MINIO', 'CLICKHOUSE', 'PUBLICATION_DB'))
    probe = '''
from importlib.metadata import version
from pathlib import Path
assert list(Path('/workspace').iterdir()) == [], 'Private/project files embedded in image'
assert Path('/tmp/requirements.txt').is_file()
assert not any(Path(p).exists() for p in ['/workspace/.env', '/root/.aws', '/root/.ssh'])
for dependency in ['pyarrow', 'boto3', 'psycopg', 'dbt-core', 'dbt-clickhouse']:
    print(dependency, version(dependency))
'''
    subprocess.run(['docker', 'run', '--rm', '--network', 'none', '--read-only',
                    '--entrypoint', 'python', image, '-I', '-B', '-c', probe], check=True)
    print('Verified dependency-only image boundaries:', info['Id'])


if __name__ == '__main__':
    check(sys.argv[1])
