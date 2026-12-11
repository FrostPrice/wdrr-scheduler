use sqlx::PgPool;
use wdrr_scheduler_core::{
    ActorId, DisplayAlias, DisplayAliasCommand, DisplayAliasRepository, DisplayAliasUpdate,
    EffectiveUserId, ErrorCode, PartitionKey, PolicyControlError, PolicyControlFuture,
};

/// Updates optional display metadata on existing scheduler targets.
#[derive(Clone)]
pub struct PostgresDisplayAliasRepository {
    pool: PgPool,
}

impl PostgresDisplayAliasRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Set a provider partition's alias, or clear it with `None`.
    pub async fn set_provider_alias(
        &self,
        partition: &PartitionKey,
        alias: Option<&DisplayAlias>,
        actor: &ActorId,
    ) -> Result<DisplayAliasUpdate, PolicyControlError> {
        self.set(partition, None, alias, actor, None).await
    }

    /// Set a user queue's alias, or clear it with `None`.
    pub async fn set_user_alias(
        &self,
        partition: &PartitionKey,
        user: &EffectiveUserId,
        alias: Option<&DisplayAlias>,
        actor: &ActorId,
    ) -> Result<DisplayAliasUpdate, PolicyControlError> {
        self.set(partition, Some(user), alias, actor, None).await
    }

    async fn set(
        &self,
        partition: &PartitionKey,
        user: Option<&EffectiveUserId>,
        alias: Option<&DisplayAlias>,
        actor: &ActorId,
        reason: Option<&ErrorCode>,
    ) -> Result<DisplayAliasUpdate, PolicyControlError> {
        let (table, user_filter, action) = if user.is_some() {
            (
                "scheduler_user_queues",
                "AND effective_user = $6",
                "user-display-alias-set",
            )
        } else {
            ("scheduler_partitions", "", "provider-display-alias-set")
        };
        let sql = format!(
            "WITH changed AS (
                 UPDATE {table} SET display_alias = $4
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 {user_filter}
                   AND display_alias IS DISTINCT FROM $4
                 RETURNING 1
             ), audited AS (
                 INSERT INTO scheduler_audit (namespace, tenant, provider, actor, effective_user, action, reason)
                 SELECT $1, $2, $3, $5, $6, $7, $8 FROM changed
                 RETURNING 1
             )
             SELECT EXISTS (SELECT 1 FROM audited),
                    EXISTS (SELECT 1 FROM {table}
                            WHERE namespace = $1 AND tenant = $2 AND provider = $3 {user_filter})"
        );
        let (changed, exists): (bool, bool) = sqlx::query_as(&sql)
            .bind(partition.namespace.as_str())
            .bind(partition.tenant.as_str())
            .bind(partition.provider.as_str())
            .bind(alias.map(DisplayAlias::as_str))
            .bind(actor.as_str())
            .bind(user.map(EffectiveUserId::as_str))
            .bind(action)
            .bind(reason.map(ErrorCode::as_str))
            .fetch_one(&self.pool)
            .await
            .map_err(|_| PolicyControlError::Unavailable)?;
        Ok(match (changed, exists) {
            (true, _) => DisplayAliasUpdate::Updated,
            (false, true) => DisplayAliasUpdate::Unchanged,
            (false, false) => DisplayAliasUpdate::Missing,
        })
    }
}

impl DisplayAliasRepository for PostgresDisplayAliasRepository {
    fn set_display_alias<'a>(
        &'a self,
        command: &'a DisplayAliasCommand,
        alias: Option<&'a DisplayAlias>,
    ) -> PolicyControlFuture<'a, DisplayAliasUpdate> {
        Box::pin(self.set(
            &command.partition,
            command.user.as_ref(),
            alias,
            &command.actor,
            Some(&command.reason),
        ))
    }
}
