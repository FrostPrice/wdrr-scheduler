//! PostgreSQL migrations and durable adapters for the WDRR scheduler core.

mod admission;
mod inspection;
mod provisioning;

pub use admission::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use inspection::PostgresInspectionRepository;
pub use provisioning::{
    PartitionProvision, PostgresPartitionProvisioner, ProvisionError, ProvisionOutcome,
};
