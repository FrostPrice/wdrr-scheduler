use super::{PostgresInspectionRepository, delivery_summary, invalid, job_summary};
use sqlx::Row;
use wdrr_scheduler_core::{
    DeliveryInspectionPage, InspectionError, InspectionFuture, JobDeliverySnapshot,
    JobInspectionScope, JobSummary, ScopedJobInspectionRepository,
};

impl ScopedJobInspectionRepository for PostgresInspectionRepository {
    fn scoped_job<'a>(
        &'a self,
        scope: &'a JobInspectionScope,
    ) -> InspectionFuture<'a, Option<JobSummary>> {
        Box::pin(async move {
            let sql = format!(
                "{} AND j.namespace = $2 AND j.tenant = $3 AND j.provider = $4 AND j.effective_user = $5",
                include_str!("sql/job.sql")
            );
            let row = sqlx::query(&sql)
                .bind(scope.job_id.as_str())
                .bind(scope.partition.namespace.as_str())
                .bind(scope.partition.tenant.as_str())
                .bind(scope.partition.provider.as_str())
                .bind(scope.effective_user.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            row.as_ref().map(job_summary).transpose()
        })
    }
    fn scoped_job_deliveries<'a>(
        &'a self,
        scope: &'a JobInspectionScope,
        page: &'a DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Option<JobDeliverySnapshot>> {
        Box::pin(async move {
            let rows = sqlx::query(include_str!("sql/scoped_job_deliveries.sql"))
                .bind(scope.job_id.as_str())
                .bind(scope.partition.namespace.as_str())
                .bind(scope.partition.tenant.as_str())
                .bind(scope.partition.provider.as_str())
                .bind(scope.effective_user.as_str())
                .bind(page.after.map(|v| v.get() as i64).unwrap_or(0))
                .bind(i64::from(page.limit()) + 1)
                .fetch_all(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            // A left-join witness proves this job exists even for an empty page.
            if first
                .try_get::<Option<String>, _>("delivery_id")
                .map_err(invalid)?
                .is_none()
            {
                return Ok(Some(JobDeliverySnapshot {
                    deliveries: vec![],
                    next_after_transition_version: None,
                }));
            }
            let deliveries = rows
                .iter()
                .take(usize::from(page.limit()))
                .map(delivery_summary)
                .collect::<Result<Vec<_>, _>>()?;
            let next_after_transition_version = if rows.len() > usize::from(page.limit()) {
                deliveries.last().map(|d| d.transition_version)
            } else {
                None
            };
            Ok(Some(JobDeliverySnapshot {
                deliveries,
                next_after_transition_version,
            }))
        })
    }
}
