#!/usr/bin/env bash
set -euo pipefail

airflow db migrate

if airflow users list --output json | python -c '
import json
import sys

users = json.load(sys.stdin)
sys.exit(0 if any(user.get("username") == "admin" for user in users) else 1)
'; then
    echo "Airflow admin user already exists."
else
    airflow users create \
        --role Admin \
        --username admin \
        --email admin \
        --firstname admin \
        --lastname admin \
        --password admin
fi

exec airflow standalone
