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

/// Cursors must be representable at PostgreSQL precision before opening a connection.
pub(crate) fn cursor_time(value: std::time::SystemTime, subtract_us: i64) -> Option<DateTime<Utc>> {
    let (duration, negative) = match value.duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => (duration, false),
        Err(error) => (error.duration(), true),
    };
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return None;
    }
    let mut micros = i64::try_from(duration.as_micros()).ok()?;
    if negative {
        micros = micros.checked_neg()?;
    }
    // PostgreSQL starts at Julian day zero, 2,440,588 days before the
    // Unix epoch. Chrono has a lower minimum and a stricter upper bound.
    // Only the retention sweep anchor has a window subtracted in the candidate SQL.
    const POSTGRES_MIN_UNIX_MICROS: i64 = -2_440_588 * 86_400_000_000;
    if micros
        .checked_sub(subtract_us)
        .is_none_or(|cutoff| cutoff < POSTGRES_MIN_UNIX_MICROS)
    {
        return None;
    }
    DateTime::from_timestamp_micros(micros)
}
