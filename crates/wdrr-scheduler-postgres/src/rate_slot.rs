use chrono::{DateTime, Datelike, Duration, Utc};

fn exportable(time: &DateTime<Utc>) -> bool {
    (1..=9999).contains(&time.year())
}

/// Calculate the exact persisted slot at PostgreSQL microsecond precision.
pub(crate) fn slot_after(anchor: DateTime<Utc>, interval_us: i64) -> Option<DateTime<Utc>> {
    if !exportable(&anchor) {
        return None;
    }
    anchor
        .checked_add_signed(Duration::microseconds(interval_us))
        .filter(exportable)
}

/// Preserve committed spacing. Both audit records and management views must
/// be able to encode the anchor and both the old and corrected slots.
pub(crate) fn next_slot(
    now: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    old_next: Option<DateTime<Utc>>,
    interval_us: i64,
) -> Option<DateTime<Utc>> {
    // Even a never-started policy must be usable for a start at database time.
    slot_after(now, interval_us)?;
    if old_next.is_some_and(|slot| !exportable(&slot)) {
        return None;
    }
    let mut next = old_next.unwrap_or(now).max(now);
    if let Some(anchor) = last {
        next = next.max(slot_after(anchor, interval_us)?);
    }
    Some(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn an_interval_can_be_exportable_only_at_policy_update_time() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let last = Utc.with_ymd_and_hms(10000, 1, 1, 0, 0, 0).unwrap() - Duration::microseconds(1);
        let interval = (last - now).num_microseconds().unwrap();
        assert_eq!(next_slot(now, None, None, interval), Some(now));
        assert_eq!(slot_after(now, interval), Some(last));
        assert_eq!(slot_after(now + Duration::microseconds(1), interval), None);
    }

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
