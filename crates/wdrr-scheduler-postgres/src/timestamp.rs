use chrono::{DateTime, Datelike, Duration, Utc};

pub(crate) fn exportable(time: &DateTime<Utc>) -> bool {
    (1..=9999).contains(&time.year())
}

/// Checked PostgreSQL microseconds within the audit and inspection range.
pub(crate) fn checked_add_micros(anchor: DateTime<Utc>, interval_us: i64) -> Option<DateTime<Utc>> {
    if !exportable(&anchor) {
        return None;
    }
    anchor
        .checked_add_signed(Duration::microseconds(interval_us))
        .filter(exportable)
}
