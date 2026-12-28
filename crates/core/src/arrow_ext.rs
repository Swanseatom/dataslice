//! Shared Arrow date/temporal and numeric helpers reused across core modules.

use arrow::array::{
    Array, Date32Array, Date64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};

pub const MS_PER_DAY: i64 = 86_400_000;
pub const SECS_PER_DAY: i64 = 86_400;

/// Returns `true` if `dt` is a signed/unsigned integer or IEEE floating-point type.
pub fn is_numeric(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

/// Convert Unix epoch days (1970-01-01 = 0) to ISO `YYYY-MM-DD` using Howard Hinnant's algorithm.
pub fn format_epoch_days(days: i32) -> String {
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

/// Returns `true` if a Unix epoch day falls on Monday–Friday.
/// Epoch day 0 (1970-01-01) was a Thursday (index 4 where 0=Sun..6=Sat).
#[inline]
pub fn is_weekday(day: i32) -> bool {
    let dow = (day as i64 + 4).rem_euclid(7);
    (1..=5).contains(&dow)
}

/// Count weekdays (Mon–Fri) strictly within `[min_day, max_day]` absent from `present`.
/// Runs in `O(present.len())` regardless of date span size (no cap needed for sentinel dates).
pub fn count_missing_weekdays(
    present: &std::collections::HashSet<i32>,
    min_day: i32,
    max_day: i32,
) -> i64 {
    if max_day < min_day {
        return 0;
    }
    let span = (max_day as i64 - min_day as i64) + 1;
    let full_weeks = span / 7;
    let rem = span % 7;
    let extra = (0..rem)
        .filter(|&k| (1..=5).contains(&(min_day as i64 + k + 4).rem_euclid(7)))
        .count() as i64;
    let total_weekdays = full_weeks * 5 + extra;
    let present_weekdays = present
        .iter()
        .filter(|&&d| (min_day..=max_day).contains(&d) && is_weekday(d))
        .count() as i64;
    (total_weekdays - present_weekdays).max(0)
}

/// Extract a Unix epoch day (`i32`) from a `Date32`, `Date64`, or `Timestamp` array row.
pub fn extract_day(array: &dyn Array, row: usize) -> Option<i32> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| a.value(row)),
        DataType::Date64 => array
            .as_any()
            .downcast_ref::<Date64Array>()
            .and_then(|a| i32::try_from(a.value(row).div_euclid(MS_PER_DAY)).ok()),
        DataType::Timestamp(unit, _) => {
            let div = match unit {
                TimeUnit::Second => SECS_PER_DAY,
                TimeUnit::Millisecond => SECS_PER_DAY * 1_000,
                TimeUnit::Microsecond => SECS_PER_DAY * 1_000_000,
                TimeUnit::Nanosecond => SECS_PER_DAY * 1_000_000_000,
            };
            match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .and_then(|a| i32::try_from(a.value(row).div_euclid(div)).ok()),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .and_then(|a| i32::try_from(a.value(row).div_euclid(div)).ok()),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .and_then(|a| i32::try_from(a.value(row).div_euclid(div)).ok()),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .and_then(|a| i32::try_from(a.value(row).div_euclid(div)).ok()),
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn epoch_day_formatting_and_weekdays() {
        assert_eq!(format_epoch_days(0), "1970-01-01");
        assert!(is_weekday(0)); // Thursday
        assert!(is_weekday(1)); // Friday
        assert!(!is_weekday(2)); // Saturday
        assert!(!is_weekday(3)); // Sunday
        assert!(is_weekday(4)); // Monday
    }

    #[test]
    fn counts_missing_weekdays_ignoring_weekends() {
        // 1970-01-01 (Thu) .. 1970-01-05 (Mon); missing Fri (1) only -> 1 missing weekday
        let present: HashSet<i32> = [0, 4].into_iter().collect();
        assert_eq!(count_missing_weekdays(&present, 0, 4), 1);
    }
}
