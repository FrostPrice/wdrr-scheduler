//! Pause the final row write after its WHERE predicate has succeeded.
use super::postgres::PostgresFixture;

pub async fn delay_write(
    f: &PostgresFixture,
    update: &'static str,
    deadline: &'static str,
) -> Result<(), sqlx::Error> {
    // The nontransactional sequence proves the write was reached while
    // its deadline was live, even when the repository rolls it back.
    sqlx::raw_sql(&format!(
        "CREATE SEQUENCE deadline_waits;
         CREATE FUNCTION delay_final_write() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE deadline timestamptz := {deadline};
         BEGIN
           IF deadline > clock_timestamp() THEN
             PERFORM nextval('deadline_waits');
             PERFORM pg_sleep_until(deadline);
           END IF;
           RETURN NULL;
         END $$;
         CREATE TRIGGER delay_final_write AFTER UPDATE OF {update}
         FOR EACH ROW EXECUTE FUNCTION delay_final_write();"
    ))
    .execute(&f.pool)
    .await?;
    Ok(())
}

pub async fn waits(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM deadline_waits WHERE is_called")
        .fetch_one(&f.pool)
        .await
}
