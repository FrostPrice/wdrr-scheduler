use std::{num::NonZeroU32, time::Duration};
use wdrr_scheduler_core::{RetryBackoff, RetryBackoffError};

fn attempt(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

#[test]
fn validates_ordered_positive_bounds_and_rounds_up_without_overflow() {
    let us = Duration::from_micros(1);
    for (initial, maximum) in [(Duration::ZERO, us), (us, Duration::ZERO), (us * 2, us)] {
        assert_eq!(
            RetryBackoff::new(initial, maximum),
            Err(RetryBackoffError::InvalidBounds)
        );
    }
    assert_eq!(
        RetryBackoff::new(Duration::from_nanos(2), Duration::from_nanos(1)),
        Err(RetryBackoffError::InvalidBounds)
    );
    let policy = RetryBackoff::new(Duration::from_nanos(1), Duration::from_nanos(1_001)).unwrap();
    assert_eq!(policy.initial_ceiling(), us);
    assert_eq!(policy.maximum_ceiling(), us * 2);
    let maximum = Duration::from_micros(i64::MAX as u64);
    assert!(RetryBackoff::new(maximum, maximum).is_ok());
    assert_eq!(
        RetryBackoff::new(us, maximum + Duration::from_nanos(1)),
        Err(RetryBackoffError::ExceedsDatabaseInteger)
    );
    assert_eq!(
        RetryBackoff::new(us, Duration::MAX),
        Err(RetryBackoffError::ExceedsDatabaseInteger)
    );
}

#[test]
fn hand_checked_equal_jitter_endpoints_grow_then_cap() {
    let policy = RetryBackoff::new(Duration::from_micros(3), Duration::from_micros(20)).unwrap();
    for (number, lower, upper) in [
        (1, 2, 3),
        (2, 3, 6),
        (3, 6, 12),
        (4, 10, 20),
        (63, 10, 20),
        (u32::MAX, 10, 20),
    ] {
        assert_eq!(
            policy.delay_after(attempt(number), 0),
            Duration::from_micros(lower)
        );
        assert_eq!(
            policy.delay_after(attempt(number), u64::MAX),
            Duration::from_micros(upper)
        );
    }
    assert_eq!(
        policy.delay_after(attempt(3), u64::MAX / 2),
        Duration::from_micros(8)
    );
    let minimum = RetryBackoff::new(Duration::from_nanos(1), Duration::from_nanos(1)).unwrap();
    assert_eq!(
        minimum.delay_after(attempt(u32::MAX), 0),
        Duration::from_micros(1)
    );
}

#[test]
fn generated_fractions_stay_positive_bounded_monotonic_and_reproducible() {
    for initial in [1, 2, 3, 17, 1000, i64::MAX as u64 / 2, i64::MAX as u64] {
        let policy = RetryBackoff::new(
            Duration::from_micros(initial),
            Duration::from_micros(i64::MAX as u64),
        )
        .unwrap();
        let mut seed = 31_u64;
        for number in [1, 2, 3, 31, 63, 64, 65, u32::MAX] {
            let lower = policy.delay_after(attempt(number), 0);
            let upper = policy.delay_after(attempt(number), u64::MAX);
            assert!(!lower.is_zero());
            assert!(lower <= upper && upper <= policy.maximum_ceiling());
            let mut fractions = vec![0, u64::MAX];
            for _ in 0..64 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                fractions.push(seed);
            }
            fractions.sort_unstable();
            let delays: Vec<_> = fractions
                .iter()
                .map(|sample| policy.delay_after(attempt(number), *sample))
                .collect();
            assert!(delays.windows(2).all(|pair| pair[0] <= pair[1]));
            for (sample, delay) in fractions.into_iter().zip(delays) {
                assert!(lower <= delay && delay <= upper);
                assert_eq!(delay, policy.delay_after(attempt(number), sample));
            }
        }
    }
}
