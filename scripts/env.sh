# Load in every new terminal:  source scripts/env.sh
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$PROJECT_ROOT/.venv/bin/activate"
set -a; source "$PROJECT_ROOT/.env"; set +a
export AIRFLOW_HOME="$PROJECT_ROOT/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://svc_airflow:${AIRFLOW_DB_PASSWORD}@localhost/airflow_metadata"
export STORAGE_ROOT="$PROJECT_ROOT/data/lake"
export AIRFLOW__CORE__PARALLELISM=8
