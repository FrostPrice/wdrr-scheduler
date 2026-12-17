mod active_queues;
mod partition_eligibility;
mod partition_health;
mod partition_wake;
mod queue_dispatch;
mod scoped_jobs;

use std::time::SystemTime;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row, postgres::PgRow};

use wdrr_scheduler_core::{
    DisplayAlias, EffectiveUserId, HeadJobSummary, InspectionError, InspectionFuture,
    InspectionPage, InspectionRepository, JobCost, JobId, NamespaceId, PartitionKey, PartitionMode,
    PartitionSummary, ProviderId, SchedulerFence, StoredJobState, TenantId, UserQueueSummary,
    UserRateScope, Weight,
};

const PARTITION_COLUMNS: &str = "namespace, tenant, provider, mode, user_rate_scope, display_alias, \
    pending_count, max_pending, max_user_pending, in_flight, max_in_flight, \
    unstarted, max_unstarted, coordinator_fence, coordinator_expires_at";

/// PostgreSQL-backed, read-only inspection. Queries never acquire row locks.
#[derive(Clone)]
pub struct PostgresInspectionRepository {
    pool: PgPool,
}

impl PostgresInspectionRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

fn invalid(_: impl std::fmt::Debug) -> InspectionError {
    InspectionError::InconsistentState
}

fn positive_u64(value: i64) -> Result<u64, InspectionError> {
    u64::try_from(value).map_err(invalid)
}

fn positive_u32(value: i32) -> Result<u32, InspectionError> {
    u32::try_from(value).map_err(invalid)
}

fn partition_key(row: &PgRow) -> Result<PartitionKey, InspectionError> {
    Ok(PartitionKey::new(
        NamespaceId::new(row.try_get::<String, _>("namespace").map_err(invalid)?)
            .map_err(invalid)?,
        TenantId::new(row.try_get::<String, _>("tenant").map_err(invalid)?).map_err(invalid)?,
        ProviderId::new(row.try_get::<String, _>("provider").map_err(invalid)?).map_err(invalid)?,
    ))
}

fn display_alias(row: &PgRow) -> Result<Option<DisplayAlias>, InspectionError> {
    row.try_get::<Option<String>, _>("display_alias")
        .map_err(invalid)?
        .map(DisplayAlias::new)
        .transpose()
        .map_err(invalid)
}

fn partition_summary(row: &PgRow) -> Result<PartitionSummary, InspectionError> {
    let mode = match row.try_get::<&str, _>("mode").map_err(invalid)? {
        "active" => PartitionMode::Active,
        "paused" => PartitionMode::Paused,
        "draining" => PartitionMode::Draining,
        _ => return Err(InspectionError::InconsistentState),
    };
    let user_rate_scope = match row.try_get::<&str, _>("user_rate_scope").map_err(invalid)? {
        "provider" => UserRateScope::ProviderOnly,
        "tenant" => UserRateScope::TenantGlobal,
        "namespace" => UserRateScope::NamespaceGlobal,
        _ => return Err(InspectionError::InconsistentState),
    };
    let fence: i64 = row.try_get("coordinator_fence").map_err(invalid)?;
    let coordinator_fence = if fence == 0 {
        None
    } else {
        Some(SchedulerFence::try_from(fence).map_err(invalid)?)
    };
    let coordinator_expires_at = row
        .try_get::<Option<DateTime<Utc>>, _>("coordinator_expires_at")
        .map_err(invalid)?
        .map(SystemTime::from);
    Ok(PartitionSummary {
        key: partition_key(row)?,
        display_alias: display_alias(row)?,
        mode,
        user_rate_scope,
        pending_count: positive_u64(row.try_get("pending_count").map_err(invalid)?)?,
        max_pending: positive_u64(row.try_get("max_pending").map_err(invalid)?)?,
        max_user_pending: positive_u64(row.try_get("max_user_pending").map_err(invalid)?)?,
        in_flight: positive_u32(row.try_get("in_flight").map_err(invalid)?)?,
        max_in_flight: positive_u32(row.try_get("max_in_flight").map_err(invalid)?)?,
        unstarted: positive_u32(row.try_get("unstarted").map_err(invalid)?)?,
        max_unstarted: positive_u32(row.try_get("max_unstarted").map_err(invalid)?)?,
        coordinator_fence,
        coordinator_expires_at,
    })
}

fn queue_summary(
    row: &PgRow,
    partition: &PartitionKey,
    user: &EffectiveUserId,
) -> Result<UserQueueSummary, InspectionError> {
    let pending_count = positive_u64(row.try_get("pending_count").map_err(invalid)?)?;
    let head_id: Option<String> = row.try_get("head_job_id").map_err(invalid)?;
    let head = if let Some(id) = head_id {
        let state = match row.try_get::<&str, _>("head_state").map_err(invalid)? {
            "pending" => StoredJobState::Pending,
            "leased" => StoredJobState::Leased,
            "retry_wait" => StoredJobState::RetryWait,
            _ => return Err(InspectionError::InconsistentState),
        };
        let ready_at: DateTime<Utc> = row.try_get("head_ready_at").map_err(invalid)?;
        let expires_at: DateTime<Utc> = row.try_get("head_expires_at").map_err(invalid)?;
        Some(HeadJobSummary {
            id: JobId::new(id).map_err(invalid)?,
            sequence: positive_u64(row.try_get("head_sequence").map_err(invalid)?)?,
            cost: JobCost::new(positive_u32(row.try_get("head_cost").map_err(invalid)?)?)
                .map_err(invalid)?,
            state,
            ready_at: ready_at.into(),
            expires_at: expires_at.into(),
        })
    } else {
        None
    };
    if (pending_count == 0) != head.is_none() {
        return Err(InspectionError::InconsistentState);
    }
    Ok(UserQueueSummary {
        partition: partition.clone(),
        effective_user: user.clone(),
        display_alias: display_alias(row)?,
        ring_position: positive_u64(row.try_get("ring_position").map_err(invalid)?)?,
        weight: Weight::new(positive_u32(row.try_get("weight").map_err(invalid)?)?)
            .map_err(invalid)?,
        deficit: positive_u64(row.try_get("deficit").map_err(invalid)?)?,
        visit_funded: row.try_get("visit_funded").map_err(invalid)?,
        pending_count,
        held: row.try_get("held").map_err(invalid)?,
        head,
    })
}

impl InspectionRepository for PostgresInspectionRepository {
    fn partition<'a>(
        &'a self,
        key: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionSummary>> {
        Box::pin(async move {
            let sql = format!(
                "SELECT {PARTITION_COLUMNS} FROM scheduler_partitions \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3"
            );
            let row = sqlx::query(&sql)
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            row.map(|row| partition_summary(&row)).transpose()
        })
    }

    fn partitions<'a>(
        &'a self,
        page: &'a InspectionPage,
    ) -> InspectionFuture<'a, Vec<PartitionSummary>> {
        Box::pin(async move {
            // Limit each indexed path before deduplication. A partition can
            // match both its canonical provider ID and its display alias.
            let prefix = format!(
                "SELECT {PARTITION_COLUMNS} FROM scheduler_partitions \
                 WHERE (namespace, tenant, provider) > ($1, $2, $3)"
            );
            let order = "ORDER BY namespace, tenant, provider LIMIT $4";
            let sql = if page.provider_match().is_some() {
                format!(
                    "({prefix} AND provider = $5 {order}) UNION \
                     ({prefix} AND display_alias = $5 {order}) {order}"
                )
            } else {
                format!("{prefix} {order}")
            };
            let mut query = sqlx::query(&sql)
                .bind(page.after.as_ref().map_or("", |key| key.namespace.as_str()))
                .bind(page.after.as_ref().map_or("", |key| key.tenant.as_str()))
                .bind(page.after.as_ref().map_or("", |key| key.provider.as_str()))
                .bind(i64::from(page.limit()));
            if let Some(filter) = page.provider_match() {
                query = query.bind(filter.as_str());
            }
            let rows = query
                .fetch_all(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            rows.iter().map(partition_summary).collect()
        })
    }

    fn user_queue<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<UserQueueSummary>> {
        Box::pin(async move {
            let row = sqlx::query(
                "SELECT q.display_alias, q.ring_position, q.weight, q.deficit, q.visit_funded, \
                 q.pending_count, q.held, j.job_id AS head_job_id, \
                 j.user_sequence AS head_sequence, j.cost AS head_cost, \
                 j.state AS head_state, j.ready_at AS head_ready_at, \
                 j.expires_at AS head_expires_at \
                 FROM scheduler_user_queues q LEFT JOIN scheduler_jobs j \
                 ON j.namespace = q.namespace AND j.tenant = q.tenant \
                 AND j.provider = q.provider AND j.effective_user = q.effective_user \
                 AND j.user_sequence = q.head_sequence \
                 WHERE q.namespace = $1 AND q.tenant = $2 AND q.provider = $3 \
                 AND q.effective_user = $4",
            )
            .bind(partition.namespace.as_str())
            .bind(partition.tenant.as_str())
            .bind(partition.provider.as_str())
            .bind(user.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| InspectionError::Unavailable)?;
            row.map(|row| queue_summary(&row, partition, user))
                .transpose()
        })
    }
}

impl wdrr_scheduler_core::JobInspectionRepository for PostgresInspectionRepository {
    fn job<'a>(
        &'a self,
        id: &'a JobId,
    ) -> InspectionFuture<'a, Option<wdrr_scheduler_core::JobSummary>> {
        Box::pin(async move {
            let row = sqlx::query(include_str!("inspection/sql/job.sql"))
                .bind(id.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            row.as_ref().map(job_summary).transpose()
        })
    }
}

fn job_summary(row: &PgRow) -> Result<wdrr_scheduler_core::JobSummary, InspectionError> {
    use wdrr_scheduler_core::{JobLeaseSummary, JobSummary, WorkerId};
    let state = match row.try_get::<&str, _>("state").map_err(invalid)? {
        "pending" => StoredJobState::Pending,
        "leased" => StoredJobState::Leased,
        "retry_wait" => StoredJobState::RetryWait,
        "succeeded" => StoredJobState::Succeeded,
        "failed" => StoredJobState::Failed,
        "expired" => StoredJobState::Expired,
        "cancelled" => StoredJobState::Cancelled,
        "sidelined" => StoredJobState::Sidelined,
        _ => return Err(InspectionError::InconsistentState),
    };
    let owner: Option<String> = row.try_get("lease_owner").map_err(invalid)?;
    let expires = optional_time(row, "lease_expires_at")?;
    let handoff = optional_time(row, "handoff_expires_at")?;
    let max_expires_at = optional_time(row, "max_lease_expires_at")?;
    let attempt_started_at = optional_time(row, "attempt_started_at")?;
    let lease = if state == StoredJobState::Leased {
        Some(JobLeaseSummary {
            worker: WorkerId::new(owner.ok_or(InspectionError::InconsistentState)?)
                .map_err(invalid)?,
            expires_at: expires.ok_or(InspectionError::InconsistentState)?,
            handoff_expires_at: handoff.ok_or(InspectionError::InconsistentState)?,
            max_expires_at,
            attempt_started_at,
        })
    } else {
        if owner.is_some()
            || expires.is_some()
            || handoff.is_some()
            || max_expires_at.is_some()
            || attempt_started_at.is_some()
        {
            return Err(InspectionError::InconsistentState);
        }
        None
    };
    let sequence = positive_u64(row.try_get("user_sequence").map_err(invalid)?)?;
    if sequence == 0 {
        return Err(InspectionError::InconsistentState);
    }
    Ok(JobSummary {
        id: JobId::new(row.try_get::<String, _>("job_id").map_err(invalid)?).map_err(invalid)?,
        partition: partition_key(row)?,
        effective_user: EffectiveUserId::new(
            row.try_get::<String, _>("effective_user")
                .map_err(invalid)?,
        )
        .map_err(invalid)?,
        sequence,
        cost: JobCost::new(positive_u32(row.try_get("cost").map_err(invalid)?)?)
            .map_err(invalid)?,
        state,
        admitted_at: required_time(row, "admitted_at")?,
        ready_at: required_time(row, "ready_at")?,
        expires_at: required_time(row, "expires_at")?,
        attempt_count: positive_u32(row.try_get("previous_attempts").map_err(invalid)?)?,
        transition_version: positive_u64(row.try_get("transition_version").map_err(invalid)?)?,
        cancellation_requested: row.try_get("cancellation_requested").map_err(invalid)?,
        is_queue_head: row.try_get("is_queue_head").map_err(invalid)?,
        lease,
    })
}
fn optional_time(row: &PgRow, column: &str) -> Result<Option<SystemTime>, InspectionError> {
    Ok(row
        .try_get::<Option<DateTime<Utc>>, _>(column)
        .map_err(invalid)?
        .map(SystemTime::from))
}
fn required_time(row: &PgRow, column: &str) -> Result<SystemTime, InspectionError> {
    optional_time(row, column)?.ok_or(InspectionError::InconsistentState)
}

impl wdrr_scheduler_core::JobDeliveryInspectionRepository for PostgresInspectionRepository {
    fn job_deliveries<'a>(
        &'a self,
        job: &'a JobId,
        page: &'a wdrr_scheduler_core::DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Vec<wdrr_scheduler_core::DeliverySummary>> {
        Box::pin(async move {
            let rows = sqlx::query(
                "SELECT delivery_id, job_id, transition_version, event_type, payload_version, \
                 octet_length(body)::bigint AS body_size, created_at, published_at, \
                 claim_generation, claim_expires_at, statement_timestamp() AS observed_at \
                 FROM scheduler_outbox WHERE job_id = $1 AND transition_version > $2 \
                 ORDER BY transition_version LIMIT $3",
            )
            .bind(job.as_str())
            .bind(page.after.map(|version| version.get() as i64).unwrap_or(0))
            .bind(i64::from(page.limit()))
            .fetch_all(&self.pool)
            .await
            .map_err(|_| InspectionError::Unavailable)?;
            rows.iter().map(delivery_summary).collect()
        })
    }
}

fn delivery_summary(row: &PgRow) -> Result<wdrr_scheduler_core::DeliverySummary, InspectionError> {
    use std::num::NonZeroU16;
    use wdrr_scheduler_core::{
        DeliveryId, DeliveryPublicationState, DeliverySummary, EventType, TransitionVersion,
    };
    let generation: i64 = row.try_get("claim_generation").map_err(invalid)?;
    let claim_expires_at = optional_time(row, "claim_expires_at")?;
    if generation < 0 || (generation == 0 && claim_expires_at.is_some()) {
        return Err(InspectionError::InconsistentState);
    }
    let observed_at = required_time(row, "observed_at")?;
    let published_at = optional_time(row, "published_at")?;
    let publication_state = if published_at.is_some() {
        DeliveryPublicationState::Published
    } else if claim_expires_at.is_some_and(|expiry| expiry > observed_at) {
        DeliveryPublicationState::Claimed
    } else if generation == i64::MAX {
        DeliveryPublicationState::GenerationExhausted
    } else if claim_expires_at.is_some() {
        DeliveryPublicationState::ClaimExpired
    } else {
        DeliveryPublicationState::Pending
    };
    let payload_version: i32 = row.try_get("payload_version").map_err(invalid)?;
    Ok(DeliverySummary {
        id: DeliveryId::new(row.try_get::<String, _>("delivery_id").map_err(invalid)?)
            .map_err(invalid)?,
        job_id: JobId::new(row.try_get::<String, _>("job_id").map_err(invalid)?)
            .map_err(invalid)?,
        transition_version: TransitionVersion::new(positive_u64(
            row.try_get("transition_version").map_err(invalid)?,
        )?)
        .map_err(invalid)?,
        event_type: EventType::new(row.try_get::<String, _>("event_type").map_err(invalid)?)
            .map_err(invalid)?,
        payload_version: NonZeroU16::new(u16::try_from(payload_version).map_err(invalid)?)
            .ok_or(InspectionError::InconsistentState)?,
        body_size: positive_u64(row.try_get("body_size").map_err(invalid)?)?,
        created_at: required_time(row, "created_at")?,
        published_at,
        claim_expires_at,
        observed_at,
        publication_state,
    })
}

impl wdrr_scheduler_core::OutboxBacklogInspectionRepository for PostgresInspectionRepository {
    fn unpublished_deliveries<'a>(
        &'a self,
        page: &'a wdrr_scheduler_core::OutboxBacklogPage,
    ) -> InspectionFuture<'a, Vec<wdrr_scheduler_core::DeliverySummary>> {
        Box::pin(async move {
            let cursor = page
                .after
                .as_ref()
                .map(|cursor| backlog_cursor_time(cursor.created_at))
                .transpose()?;
            // Separate statement shapes allow the continuation to be an index
            // range bound, without a nullable-OR cursor predicate.
            let continuation = if cursor.is_some() {
                " AND (created_at, delivery_id) > ($2, $3)"
            } else {
                ""
            };
            let sql = format!(
                "SELECT delivery_id, job_id, transition_version, event_type, payload_version, \
                 octet_length(body)::bigint AS body_size, created_at, published_at, \
                 claim_generation, claim_expires_at, statement_timestamp() AS observed_at \
                 FROM scheduler_outbox WHERE published_at IS NULL{continuation} \
                 ORDER BY created_at, delivery_id LIMIT $1"
            );
            let mut query = sqlx::query(&sql).bind(i64::from(page.limit()));
            if let (Some(timestamp), Some(after)) = (cursor, &page.after) {
                query = query.bind(timestamp).bind(after.delivery_id.as_str());
            }
            let rows = query.fetch_all(&self.pool).await.map_err(backlog_error)?;
            rows.iter().map(delivery_summary).collect()
        })
    }
}

fn backlog_cursor_time(value: SystemTime) -> Result<DateTime<Utc>, InspectionError> {
    let (duration, negative) = match value.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(duration) => (duration, false),
        Err(error) => (error.duration(), true),
    };
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return Err(InspectionError::InvalidCursor);
    }
    let mut micros =
        i64::try_from(duration.as_micros()).map_err(|_| InspectionError::InvalidCursor)?;
    if negative {
        micros = micros.checked_neg().ok_or(InspectionError::InvalidCursor)?;
    }
    DateTime::from_timestamp_micros(micros).ok_or(InspectionError::InvalidCursor)
}
fn backlog_error(error: sqlx::Error) -> InspectionError {
    match error
        .as_database_error()
        .and_then(|error| error.code())
        .as_deref()
    {
        Some("22008" | "22003") => InspectionError::InvalidCursor,
        _ => InspectionError::Unavailable,
    }
}

impl wdrr_scheduler_core::OutboxHealthInspectionRepository for PostgresInspectionRepository {
    fn backlog_health<'a>(
        &'a self,
        limit: wdrr_scheduler_core::OutboxHealthLimit,
    ) -> InspectionFuture<'a, wdrr_scheduler_core::OutboxBacklogHealth> {
        Box::pin(async move {
            // Windowing and aggregation operate on the capped index prefix,
            // not the whole backlog. The extra row only determines completeness.
            let row = sqlx::query(
                "WITH bounded AS ( \
                   SELECT created_at, delivery_id, claim_generation, claim_expires_at \
                   FROM scheduler_outbox WHERE published_at IS NULL \
                   ORDER BY created_at, delivery_id LIMIT ($1::bigint + 1) \
                 ), sample AS ( \
                   SELECT *, row_number() OVER (ORDER BY created_at, delivery_id) AS position \
                   FROM bounded \
                 ) SELECT statement_timestamp() AS observed_at, \
                   count(*) FILTER (WHERE position <= $1) AS sampled_count, \
                   count(*) <= $1 AS complete, \
                   min(created_at) FILTER (WHERE position <= $1) AS oldest_created_at, \
                   count(*) FILTER (WHERE position <= $1 AND claim_generation < 9223372036854775807 \
                     AND COALESCE(claim_expires_at, created_at) <= statement_timestamp()) AS ready_to_claim, \
                   count(*) FILTER (WHERE position <= $1 AND claim_generation < 9223372036854775807 \
                     AND claim_expires_at IS NULL AND created_at > statement_timestamp()) AS not_yet_eligible, \
                   count(*) FILTER (WHERE position <= $1 AND claim_expires_at > statement_timestamp()) AS claimed, \
                   count(*) FILTER (WHERE position <= $1 AND claim_generation = 9223372036854775807 \
                     AND (claim_expires_at IS NULL OR claim_expires_at <= statement_timestamp())) AS generation_exhausted, \
                   count(*) FILTER (WHERE position <= $1 AND (claim_generation < 0 \
                     OR (claim_generation = 0 AND claim_expires_at IS NOT NULL))) AS invalid_count \
                 FROM sample"
            ).bind(i64::from(limit.get())).fetch_one(&self.pool).await
                .map_err(|_| InspectionError::Unavailable)?;
            if row.try_get::<i64, _>("invalid_count").map_err(invalid)? != 0 {
                return Err(InspectionError::InconsistentState);
            }
            let count = |name: &str| -> Result<u16, InspectionError> {
                u16::try_from(row.try_get::<i64, _>(name).map_err(invalid)?).map_err(invalid)
            };
            let sampled_count = count("sampled_count")?;
            let ready_to_claim = count("ready_to_claim")?;
            let not_yet_eligible = count("not_yet_eligible")?;
            let claimed = count("claimed")?;
            let generation_exhausted = count("generation_exhausted")?;
            let oldest_created_at = optional_time(&row, "oldest_created_at")?;
            if sampled_count > limit.get()
                || u32::from(ready_to_claim)
                    + u32::from(not_yet_eligible)
                    + u32::from(claimed)
                    + u32::from(generation_exhausted)
                    != u32::from(sampled_count)
                || (sampled_count == 0) != oldest_created_at.is_none()
            {
                return Err(InspectionError::InconsistentState);
            }
            Ok(wdrr_scheduler_core::OutboxBacklogHealth {
                observed_at: required_time(&row, "observed_at")?,
                sampled_count,
                complete: row.try_get("complete").map_err(invalid)?,
                oldest_created_at,
                ready_to_claim,
                not_yet_eligible,
                claimed,
                generation_exhausted,
            })
        })
    }
}
