//! Export from Rust metadata, independent of the committed OpenAPI artifact.
use std::{env, error::Error, fs, path::Path};
fn main() -> Result<(), Box<dyn Error>> {
    let generated = serde_json::to_string_pretty(&wdrr_scheduler_management::openapi())? + "\n";
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("openapi.json");
    match env::args().nth(1).as_deref() {
        None => print!("{generated}"),
        Some("--write") => fs::write(path, generated)?,
        Some("--check") => {
            if fs::read_to_string(path)? != generated {
                return Err("openapi.json is stale; run cargo run -p wdrr-scheduler-management --example export_openapi -- --write".into());
            }
        }
        _ => return Err("usage: export_openapi [--write|--check]".into()),
    }
    Ok(())
}
