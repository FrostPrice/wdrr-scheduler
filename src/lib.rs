//! Compatibility facade for the WDRR scheduler core and PostgreSQL adapter.

pub use wdrr_scheduler_core::*;

mod postgres;
mod postgres_inspection;

pub use postgres::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use postgres_inspection::PostgresInspectionRepository;
