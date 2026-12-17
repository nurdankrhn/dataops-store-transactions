import re
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG, Variable, task
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator


# ==========================================================
# Configuration
# ==========================================================

SSH_CONN_ID = "spark_ssh_conn"

COMMIT_VARIABLE = "store_transactions_last_successful_commit"

APPLICATION_NAME = "clean_store_transactions.py"

REMOTE_APPLICATION_PATH = (
    f"/home/ssh_train/{APPLICATION_NAME}"
)

SPARK_PACKAGES = (
    "org.apache.hadoop:hadoop-aws:3.4.2,"
    "org.postgresql:postgresql:42.7.5"
)


# ==========================================================
# Get current Git bundle version
# ==========================================================

def get_bundle_commit():

    repo_root = Path(__file__).resolve().parent.parent

    # GitDagBundle stores versioned repositories
    # under directories named after their commit SHA.
    if re.fullmatch(r"[0-9a-f]{40}", repo_root.name):
        return repo_root.name

    return subprocess.check_output(
        ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
        text=True
    ).strip()


# ==========================================================
# DAG Definition
# ==========================================================

default_args = {
    "owner": "nurdan",
    "retries": 1,
    "retry_delay": timedelta(seconds=30)
}


with DAG(
    dag_id="store_transactions_dataops",
    description="Automated DataOps pipeline for store transactions",
    start_date=pendulum.datetime(2025, 1, 1, tz="Europe/Istanbul"),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args=default_args,
    tags=["dataops", "pyspark", "rustfs", "postgresql", "cicd"]
) as dag:

    # ======================================================
    # Task 1: Check for a new Git commit
    # ======================================================

    @task.short_circuit()
    def check_new_commit():

        current_commit = get_bundle_commit()

        last_commit = Variable.get(
            COMMIT_VARIABLE,
            default=None
        )

        print(f"Current commit: {current_commit}")
        print(f"Last successful commit: {last_commit}")

        if current_commit == last_commit:
            print("No new commit detected. Skipping pipeline.")
            return False

        print("New commit detected. Starting deployment.")

        return current_commit


    # ======================================================
    # Task 2: Automatically deploy PySpark application
    # ======================================================

    @task
    def deploy_application():

        repo_root = Path(__file__).resolve().parent.parent

        local_application_path = (
            repo_root / "applications" / APPLICATION_NAME
        )

        if not local_application_path.is_file():
            raise FileNotFoundError(local_application_path)

        ssh_hook = SSHHook(
            ssh_conn_id=SSH_CONN_ID
        )

        with ssh_hook.get_conn() as ssh_client:

            with ssh_client.open_sftp() as sftp:

                sftp.put(
                    str(local_application_path),
                    REMOTE_APPLICATION_PATH
                )

        print(f"Application deployed: {REMOTE_APPLICATION_PATH}")


    # ======================================================
    # Task 3: Execute PySpark application remotely
    # ======================================================

    run_spark_etl = SSHOperator(
        task_id="run_spark_etl",
        ssh_conn_id=SSH_CONN_ID,
        command=(
            "/opt/spark/bin/spark-submit "
            "--master local[2] "
            f"--packages {SPARK_PACKAGES} "
            f"{REMOTE_APPLICATION_PATH}"
        ),
        cmd_timeout=1200,
        get_pty=True,
        do_xcom_push=False
    )


    # ======================================================
    # Task 4: Record the successfully processed commit
    # ======================================================

    @task
    def record_successful_commit(commit_sha):

        Variable.set(
            COMMIT_VARIABLE,
            commit_sha
        )

        print(f"Successfully processed commit: {commit_sha}")


    # ======================================================
    # Task Dependencies
    # ======================================================

    commit = check_new_commit()
    deployment = deploy_application()
    record_commit = record_successful_commit(commit)

    commit >> deployment >> run_spark_etl >> record_commit
