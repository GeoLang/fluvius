use jiff::Timestamp;
use jiff::fmt::temporal::DateTimePrinter;
use jiff::tz::Offset;
use serde::{Deserialize, Deserializer, Serializer};

fn fraction_group_printer(timestamp: Timestamp) -> DateTimePrinter {
    // chrono writes 0, 3, 6 or 9 fractional digits, the fewest that hold the value
    let nanosecond = timestamp.subsec_nanosecond();
    let digits = if nanosecond == 0 {
        0
    } else if nanosecond % 1_000_000 == 0 {
        3
    } else if nanosecond % 1_000 == 0 {
        6
    } else {
        9
    };
    DateTimePrinter::new().precision(Some(digits))
}

pub fn serialize<S: Serializer>(timestamp: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&fraction_group_printer(*timestamp).timestamp_to_string(timestamp))
}

fn parse(text: &str) -> Result<Timestamp, jiff::Error> {
    // jiff rejects chrono's Display form `2026-09-23 00:00:00 UTC` and a space before the offset
    let text = text.trim_end();
    let utc_start = text.len().saturating_sub(3);
    if text
        .get(utc_start..)
        .is_some_and(|zone| zone.eq_ignore_ascii_case("utc"))
    {
        return format!("{}Z", text[..utc_start].trim_end()).parse();
    }
    if let Some((date_time, offset)) = text.rsplit_once(' ')
        && offset.starts_with(['+', '-', 'Z', 'z'])
    {
        return format!("{}{offset}", date_time.trim_end()).parse();
    }
    text.parse()
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
    let text = String::deserialize(deserializer)?;
    parse(&text).map_err(serde::de::Error::custom)
}

pub fn human_readable(timestamp: Timestamp) -> String {
    let civil = Offset::UTC.to_datetime(timestamp);
    let text = fraction_group_printer(timestamp)
        .separator(b' ')
        .datetime_to_string(&civil);
    format!("{text} UTC")
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEPTEMBER_23_2026: i64 = 1_790_121_600;

    #[test]
    fn human_readable_separates_with_a_space_and_ends_in_utc() {
        let whole = Timestamp::from_second(SEPTEMBER_23_2026).unwrap();
        assert_eq!(human_readable(whole), "2026-09-23 00:00:00 UTC");

        let half = Timestamp::new(SEPTEMBER_23_2026, 500_000_000).unwrap();
        assert_eq!(human_readable(half), "2026-09-23 00:00:00.500 UTC");

        let micros = Timestamp::new(SEPTEMBER_23_2026, 123_450_000).unwrap();
        assert_eq!(human_readable(micros), "2026-09-23 00:00:00.123450 UTC");
    }

    #[test]
    fn parses_rfc3339_a_utc_suffix_and_a_spaced_offset() {
        let whole = Timestamp::from_second(SEPTEMBER_23_2026).unwrap();
        let half = Timestamp::new(SEPTEMBER_23_2026, 500_000_000).unwrap();
        let cases = [
            ("2026-09-23T00:00:00Z", whole),
            ("2026-09-23t00:00:00z", whole),
            ("2026-09-23 00:00:00Z", whole),
            ("2026-09-23T00:00:00+00:00", whole),
            ("2026-09-23T00:00:00+0000", whole),
            ("2026-09-23T02:00:00+02:00", whole),
            ("2026-09-22T19:00:00-05:00", whole),
            ("2026-09-23T00:00:00.5Z", half),
            ("2026-09-23T00:00:00.500Z", half),
            ("2026-09-23T00:00:00.500000000+00:00", half),
            ("2026-09-23 00:00:00 UTC", whole),
            ("2026-09-23 00:00:00.500 UTC", half),
            ("2026-09-23T00:00:00utc", whole),
            ("2026-09-23T02:00:00 +02:00", whole),
            ("2026-09-23T00:00:00Z ", whole),
        ];
        for (text, expected) in cases {
            assert_eq!(parse(text).unwrap(), expected, "{text}");
        }
    }
}
