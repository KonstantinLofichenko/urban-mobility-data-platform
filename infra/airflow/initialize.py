"""Initialize only Airflow metadata/auth volumes after approved PG provisioning."""
import json
import os
from pathlib import Path
import subprocess


def ensure_auth(path, password):
    """Never replace a persisted administrator credential on a repeated init."""
    if path.exists():
        if json.loads(path.read_text()) != {'airflow_admin': password}:
            raise RuntimeError('Persisted Airflow auth differs; review instead of rotating credentials')
    else:
        with path.open('x') as output:
            json.dump({'airflow_admin': password}, output)
        path.chmod(0o600)


def main():
    required = ['AIRFLOW_DB_PASSWORD', 'AIRFLOW_FERNET_KEY', 'AIRFLOW_JWT_SECRET',
                'AIRFLOW_API_SECRET_KEY', 'AIRFLOW_ADMIN_PASSWORD']
    if any(not os.environ.get(k) or os.environ[k] == 'not_configured'
           or os.environ[k].startswith('replace_') for k in required):
        raise SystemExit('Airflow secrets missing/placeholders; run prepare_env.py first')
    uid = int(os.environ.get('AIRFLOW_UID', '50000'))
    for name in ['logs', 'auth']:
        path = Path('/opt/airflow') / name
        path.mkdir(parents=True, exist_ok=True)
        os.chown(path, uid, 0)
        path.chmod(0o770)
    auth = Path('/opt/airflow/auth/passwords.json')
    ensure_auth(auth, os.environ['AIRFLOW_ADMIN_PASSWORD'])
    os.chown(auth, uid, 0)
    # Migrations target only the dedicated mobility_airflow database, not Metabase.
    secret_env = {k: v for k, v in os.environ.items() if k != 'AIRFLOW_ADMIN_PASSWORD'}
    subprocess.run(['airflow', 'db', 'migrate'], check=True, user=uid, group=0, env=secret_env)
    print('Airflow metadata migration/auth initialization complete; credentials not displayed.')


if __name__ == '__main__':
    main()
