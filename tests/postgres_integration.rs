mod support {
    pub mod postgres;
}

use sqlx::Acquire;
use support::postgres::PostgresFixture;

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL; run explicitly with --ignored"]
async fn postgres_fixture_provides_isolated_transactional_state()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let mut connection = fixture.pool.acquire().await?;

    sqlx::query("CREATE TEMP TABLE fixture_probe (value integer NOT NULL)")
        .execute(&mut *connection)
        .await?;
    let mut transaction = connection.begin().await?;
    sqlx::query("INSERT INTO fixture_probe (value) VALUES (1)")
        .execute(&mut *transaction)
        .await?;
    transaction.rollback().await?;

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM fixture_probe")
        .fetch_one(&mut *connection)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}
