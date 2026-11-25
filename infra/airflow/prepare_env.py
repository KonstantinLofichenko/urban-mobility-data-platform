"""Append new Airflow-only secrets to ignored .env; never rotate existing values."""
import base64
import os
from pathlib import Path
import secrets

ROOT = Path(__file__).resolve().parents[2]


def main():
    path = ROOT / '.env'
    if not path.is_file():
        raise SystemExit('Create the existing project .env first; do not overwrite it.')
    text = path.read_text()
    keys = {line.split('=', 1)[0].strip() for line in text.splitlines() if '=' in line and not line.lstrip().startswith('#')}
    values = {
        'AIRFLOW_DB_PASSWORD': secrets.token_hex(32),
        'AIRFLOW_FERNET_KEY': base64.urlsafe_b64encode(os.urandom(32)).decode(),
        'AIRFLOW_JWT_SECRET': secrets.token_hex(32),
        'AIRFLOW_API_SECRET_KEY': secrets.token_hex(32),
        'AIRFLOW_ADMIN_PASSWORD': secrets.token_hex(32),
    }
    new = {k: v for k, v in values.items() if k not in keys}
    if new:
        with path.open('a') as stream:
            stream.write('\n# M1.6.1 Airflow (new secrets; existing credentials untouched)\n')
            for key, value in new.items():
                stream.write(f'{key}={value}\n')
    print(f'Added {len(new)} Airflow-only variables to ignored .env; no values displayed. Existing keys preserved.')


if __name__ == '__main__':
    main()
