//! PostgreSQL adapter method and feature tests (see the `adapter` module).
//!
//! Recording runs each test in a schema named `<test_name>___<timestamp>___`,
//! 22 characters longer than the test name, and Postgres truncates an
//! identifier to 63 bytes. A longer name records against a schema whose name
//! no longer matches the one in the SQL, so keep test names here to 41
//! characters where the test looks its own schema up in the catalog.

use crate::common::FS_RUNNER;

use dbt_adapter_core::AdapterType;
use dbt_common::{FsResult, current_function_name};
use dbt_test_utils::adapter_record_replay::run_fs_record_replay_task_seq;

async fn run_fs_record_replay_postgres(test_name: &str, project_path: &str) -> FsResult<()> {
    run_fs_record_replay_task_seq(
        env!("CARGO_MANIFEST_DIR"),
        &FS_RUNNER,
        test_name,
        project_path,
        AdapterType::Postgres.as_ref(),
        None,
        &["compile"],
        None,
        &[],
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_create_schema() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/create_schema")
        .await
}

#[dbt_runtime::test]
async fn adapters_postgres_drop_schema() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/drop_schema").await
}

#[dbt_runtime::test]
async fn adapters_postgres_get_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/get_relation").await
}

#[dbt_runtime::test]
async fn adapters_postgres_drop_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/drop_relation")
        .await
}

#[dbt_runtime::test]
async fn adapters_postgres_get_columns_in_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/get_columns_in_relation",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_expand_target_column_types() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/expand_target_column_types",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_list_schemas() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/list_schemas").await
}

#[dbt_runtime::test]
async fn adapters_postgres_get_missing_columns() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/get_missing_columns",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_check_schema_exists() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/check_schema_exists",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_load_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/load_relation")
        .await
}

#[dbt_runtime::test]
async fn adapters_postgres_truncate_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/truncate_relation",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_column_methods() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/column_methods",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_render_raw_constraint() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/render_raw_constraint",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_get_incremental_strategy_macro() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/get_incremental_strategy_macro",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_flags() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/flags").await
}

#[dbt_runtime::test]
async fn adapters_postgres_verify_database() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/verify_database",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_rename_relation() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/rename_relation",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_convert_type() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/convert_type").await
}

#[dbt_runtime::test]
async fn adapters_postgres_add_query() -> FsResult<()> {
    run_fs_record_replay_postgres(current_function_name!(), "tests/data/adapter/add_query").await
}

#[dbt_runtime::test]
async fn adapters_postgres_run_query_then_using_agate_table() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/run_query_then_using_agate_table",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_quote_as_configured_default() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/quote_as_configured_default",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_quote_as_configured_provided() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/quote_as_configured_provided",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_get_hard_deletes_behavior() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/get_hard_deletes_behavior",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_api_relation_create() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/api_relation_create",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_assert_valid_snapshot_target_given_strategy() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/assert_valid_snapshot_target_given_strategy",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_seed_datatypes() -> FsResult<()> {
    run_fs_record_replay_task_seq(
        env!("CARGO_MANIFEST_DIR"),
        &FS_RUNNER,
        current_function_name!(),
        "tests/data/adapter/seed_datatypes/postgres",
        AdapterType::Postgres.as_ref(),
        None,
        &["seed"],
        None,
        &[],
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_seed_empty() -> FsResult<()> {
    run_fs_record_replay_task_seq(
        env!("CARGO_MANIFEST_DIR"),
        &FS_RUNNER,
        current_function_name!(),
        "tests/data/adapter/seed_empty",
        AdapterType::Postgres.as_ref(),
        None,
        &["seed"],
        Some("--empty".to_string()),
        &[],
    )
    .await
}

/// The schema is listed once (`pg_tables`, `pg_views` and `pg_matviews`, plus
/// the `pg_depend` links), and both `get_relation` calls are answered from the
/// relation cache.
#[dbt_runtime::test]
async fn adapters_postgres_get_relation_from_cache() -> FsResult<()> {
    run_fs_record_replay_postgres(
        current_function_name!(),
        "tests/data/adapter/get_relation_from_cache",
    )
    .await
}

#[dbt_runtime::test]
async fn adapters_postgres_relation_no_hydration() -> FsResult<()> {
    run_fs_record_replay_task_seq(
        env!("CARGO_MANIFEST_DIR"),
        &FS_RUNNER,
        current_function_name!(),
        "tests/data/adapter/get_relation_no_hydration",
        AdapterType::Postgres.as_ref(),
        None,
        &["run-operation check_get_relation"],
        None,
        &[],
    )
    .await
}

/// Postgres records no table last-modified time, so a source with a
/// freshness config and no `loaded_at_field` is reported as not supported
/// (as dbt-postgres 1.x does) instead of panicking.
#[dbt_runtime::test]
async fn adapters_postgres_metadata_freshness() -> FsResult<()> {
    run_fs_record_replay_task_seq(
        env!("CARGO_MANIFEST_DIR"),
        &FS_RUNNER,
        current_function_name!(),
        "tests/data/adapter/metadata_source_freshness",
        AdapterType::Postgres.as_ref(),
        None,
        // run_0 creates the relations the test reads.
        &["run-operation seed_postgres", "source freshness"],
        None,
        &[],
    )
    .await
}
