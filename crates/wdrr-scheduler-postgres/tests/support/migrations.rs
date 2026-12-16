use std::{future::Future, pin::Pin};

// Use SQLx's public source extension rather than mutate its hidden Migrator fields.
#[derive(Debug)]
pub struct Before(pub i64);
impl sqlx::migrate::MigrationSource<'static> for Before {
    fn resolve(
        self,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<sqlx::migrate::Migration>,
                        Box<dyn std::error::Error + Send + Sync>,
                    >,
                > + Send
                + 'static,
        >,
    > {
        Box::pin(async move {
            Ok(sqlx::migrate!("./migrations")
                .iter()
                .filter(|m| m.version < self.0)
                .cloned()
                .collect())
        })
    }
}
