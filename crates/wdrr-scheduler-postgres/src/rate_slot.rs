use chrono::{DateTime, Datelike, Duration, Utc};

/// Preserve committed spacing. Both audit records and management views must
/// be able to encode the anchor and both the old and corrected slots.
pub(crate) fn next_slot(
    now: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    old_next: Option<DateTime<Utc>>,
    interval_us: i64,
) -> Option<DateTime<Utc>> {
    let exportable = |time: &DateTime<Utc>| (1..=9999).contains(&time.year());
    let delta = Duration::microseconds(interval_us);
    // Even a never-started policy must be usable for a start at database time.
    now.checked_add_signed(delta).filter(exportable)?;
    if !last.iter().chain(old_next.iter()).all(exportable) {
        return None;
    }
    let mut next = old_next.unwrap_or(now).max(now);
    if let Some(anchor) = last {
        next = next.max(anchor.checked_add_signed(delta)?);
    }
    Some(next).filter(exportable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn rate_slots_must_fit_the_audit_year_range() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(10000, 1, 1, 0, 0, 0).unwrap();
        let micros = (end - now).num_microseconds().unwrap();
        assert_eq!(
            next_slot(now, Some(now), None, micros - 1),
            Some(end - Duration::microseconds(1))
        );
        assert_eq!(next_slot(now, None, None, micros), None);
        assert_eq!(next_slot(now, None, Some(end), 1), None);
        assert_eq!(
            next_slot(now, Some(end - Duration::microseconds(1)), None, 1),
            None
        );
        assert_eq!(
            next_slot(
                now,
                Some(Utc.with_ymd_and_hms(0, 1, 1, 0, 0, 0).unwrap()),
                None,
                1
            ),
            None
        );
    }
}
