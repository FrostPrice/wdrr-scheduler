mod support {
    pub mod postgres;
}

use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn audit_scope_upgrade_preserves_existing_rows() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    sqlx::raw_sql(include_str!(
        "../migrations/202609250001_create_scheduler_schema.sql"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action) \
         VALUES ('sample', 'tenant-1', 'provider-1', 'operator-1', 'partition-provisioned')",
    )
    .execute(&fixture.pool)
    .await?;

    sqlx::migrate!("./migrations").run(&fixture.pool).await?;
    sqlx::raw_sql(include_str!(
        "../migrations/20260928143045_allow_global_audit_scope.sql"
    ))
    .execute(&fixture.pool)
    .await?;

    let scope: String = sqlx::query_scalar("SELECT scope FROM scheduler_audit")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(scope, "partition");
    sqlx::query(
        "INSERT INTO scheduler_audit (scope, actor, action) \
         VALUES ('global', 'operator-1', 'capacity-provisioned')",
    )
    .execute(&fixture.pool)
    .await?;
    assert!(
        sqlx::query(
            "INSERT INTO scheduler_audit (scope, namespace, actor, action) \
             VALUES ('global', 'sample', 'operator-1', 'invalid')",
        )
        .execute(&fixture.pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "INSERT INTO scheduler_audit (actor, action) \
             VALUES ('operator-1', 'missing-partition')",
        )
        .execute(&fixture.pool)
        .await
        .is_err()
    );
    Ok(())
}
