"""Shared Astronomer Cosmos configuration for dbt v2 on BigQuery."""

import os
from pathlib import Path

from cosmos import ExecutionConfig, ExecutionMode, InvocationMode, ProfileConfig, ProjectConfig

DBT_PROJECT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt_project"))
DBT_PROFILES_DIR = Path(os.environ.get("DBT_PROFILES_DIR", str(DBT_PROJECT_DIR)))
DBT_EXECUTABLE_PATH = os.environ.get("DBT_EXECUTABLE_PATH", "/opt/airflow/dbt_venv/bin/dbt")


def get_project_config() -> ProjectConfig:
    """Return Cosmos ProjectConfig pointing to the mounted dbt_project."""
    return ProjectConfig(dbt_project_path=DBT_PROJECT_DIR)


def get_profile_config() -> ProfileConfig:
    """Return Cosmos ProfileConfig reusing dbt_project/profiles.yml via env vars."""
    return ProfileConfig(
        profile_name="cmed_compliance",
        target_name="dev",
        profiles_yml_filepath=DBT_PROFILES_DIR / "profiles.yml",
    )


def get_execution_config() -> ExecutionConfig:
    """Return Cosmos ExecutionConfig invoking the isolated dbt v2 binary via subprocess."""
    return ExecutionConfig(
        dbt_executable_path=DBT_EXECUTABLE_PATH,
        execution_mode=ExecutionMode.LOCAL,
        invocation_mode=InvocationMode.SUBPROCESS,
    )
