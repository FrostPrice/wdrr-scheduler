//! PostgreSQL migrations and durable adapters for the WDRR scheduler core.

mod admission;
mod inspection;

pub use admission::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use inspection::PostgresInspectionRepository;
