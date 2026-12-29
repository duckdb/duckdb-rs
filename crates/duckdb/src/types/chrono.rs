//! Convert most of the [Time Strings](https://duckdb.org/docs/stable/sql/functions/date) to chrono types.

use chrono::{
    DateTime, Datelike, Duration, FixedOffset, Local, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike, Utc,
    format::{Parsed, StrftimeItems, parse},
};
use num_integer::Integer;
use std::fmt::Write;

use crate::{
    Result,
    types::{FromSql, FromSqlError, FromSqlResult, TimeUnit, ToSql, ToSqlOutput, ValueRef},
};

use super::Value;

/// ISO 8601 calendar date without timezone => "YYYY-MM-DD"
impl ToSql for NaiveDate {
    #[inline]
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        let mut buffer = String::with_capacity(10);
        write!(buffer, "{:04}-{:02}-{:02}", self.year(), self.month(), self.day()).unwrap();
        Ok(ToSqlOutput::from(buffer))
    }
}

/// "YYYY-MM-DD" => ISO 8601 calendar date without timezone.
impl FromSql for NaiveDate {
    #[inline]
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        Ok(NaiveDateTime::column_result(value)?.date())
    }
}

/// ISO 8601 time without timezone => "HH:MM:SS.SSS"
impl ToSql for NaiveTime {
    #[inline]
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        let mut buffer = String::with_capacity(12);
        write!(
            buffer,
            "{:02}:{:02}:{:02}.{:06}",
            self.hour(),
            self.minute(),
            self.second(),
            self.nanosecond() / 1_000
        )
        .unwrap();
        Ok(ToSqlOutput::from(buffer))
    }
}

/// "HH:MM"/"HH:MM:SS"/"HH:MM:SS.SSS" => ISO 8601 time without timezone.
impl FromSql for NaiveTime {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        // A bare time has no date, so NaiveDateTime cannot parse it.
        if let ValueRef::Text(_) = value {
            let s = value.as_str()?;
            if let Ok(time) = Self::parse_from_str(s, "%T%.f").or_else(|_| Self::parse_from_str(s, "%H:%M")) {
                return Ok(time);
            }
        }
        Ok(NaiveDateTime::column_result(value)?.time())
    }
}

/// ISO 8601 combined date and time without timezone =>
/// "YYYY-MM-DD HH:MM:SS.SSS"
impl ToSql for NaiveDateTime {
    #[inline]
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        let mut buffer = String::with_capacity(26);
        write!(
            buffer,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
            self.year(),
            self.month(),
            self.day(),
            self.hour(),
            self.minute(),
            self.second(),
            self.nanosecond() / 1_000
        )
        .unwrap();
        Ok(ToSqlOutput::from(buffer))
    }
}

/// "YYYY-MM-DD HH:MM:SS"/"YYYY-MM-DD HH:MM:SS.SSS" => ISO 8601 combined date
/// and time without timezone. ("YYYY-MM-DDTHH:MM:SS"/"YYYY-MM-DDTHH:MM:SS.SSS"
/// also supported). A UTC offset in text is ignored, keeping the wall time.
/// "YYYY-MM-DD" is read as midnight.
impl FromSql for NaiveDateTime {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Timestamp(tu, t) => {
                // Floor division keeps the sub-second part non-negative for
                // timestamps before 1970-01-01.
                let (secs, nsecs) = match tu {
                    TimeUnit::Second => (t, 0),
                    TimeUnit::Millisecond => {
                        let (secs, millis) = t.div_mod_floor(&1000);
                        (secs, millis * 1_000_000)
                    }
                    TimeUnit::Microsecond => {
                        let (secs, micros) = t.div_mod_floor(&1_000_000);
                        (secs, micros * 1000)
                    }
                    TimeUnit::Nanosecond => t.div_mod_floor(&NANOS_PER_SECOND),
                };
                Ok(DateTime::from_timestamp(secs, nsecs as u32).unwrap().naive_utc())
            }
            ValueRef::Date32(d) => Ok(DateTime::from_timestamp(24 * 3600 * (d as i64), 0).unwrap().naive_utc()),
            ValueRef::Time64(TimeUnit::Microsecond, d) => Ok(DateTime::from_timestamp(
                d / 1_000_000,
                ((d % 1_000_000) * 1_000) as u32,
            )
            .unwrap()
            .naive_utc()),
            ValueRef::Text(_) => Ok(parse_timestamp(value.as_str()?)?.0),
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

fn parse_error(err: chrono::ParseError) -> FromSqlError {
    FromSqlError::Other(Box::new(err))
}

fn parse_timestamp(s: &str) -> FromSqlResult<(NaiveDateTime, Option<FixedOffset>)> {
    let (date, rest) = NaiveDate::parse_and_remainder(s, "%F").map_err(parse_error)?;
    if rest.is_empty() {
        return Ok((date.and_time(NaiveTime::MIN), None));
    }

    // Chrono's format whitespace can match zero characters. Require an actual separator.
    let time = rest
        .strip_prefix(|c: char| c == 'T' || c.is_whitespace())
        .ok_or_else(|| FromSqlError::Other("missing datetime separator".into()))?;
    let (time, offset) = NaiveTime::parse_and_remainder(time, "%T%.f").map_err(parse_error)?;
    let wall = date.and_time(time);
    if offset.is_empty() {
        return Ok((wall, None));
    }

    // DuckDB omits zero offset minutes, which only `%#z` accepts.
    let mut parsed = Parsed::new();
    parse(&mut parsed, offset, StrftimeItems::new("%#z")).map_err(parse_error)?;
    Ok((wall, Some(parsed.to_fixed_offset().map_err(parse_error)?)))
}

/// Date and time with time zone => UTC RFC3339 timestamp
/// ("YYYY-MM-DD HH:MM:SS.SSS+00:00").
impl<Tz: TimeZone> ToSql for DateTime<Tz> {
    #[inline]
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        let utc = self.with_timezone(&Utc);
        let mut buffer = String::with_capacity(29);
        write!(
            buffer,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}+00:00",
            utc.year(),
            utc.month(),
            utc.day(),
            utc.hour(),
            utc.minute(),
            utc.second(),
            utc.nanosecond() / 1_000
        )
        .unwrap();
        Ok(ToSqlOutput::from(buffer))
    }
}

/// RFC3339 ("YYYY-MM-DD HH:MM:SS.SSS[+-]HH[:MM]") into `DateTime<Utc>`.
/// Text without an offset is read as UTC.
impl FromSql for DateTime<Utc> {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        if let ValueRef::Text(_) = value {
            let (wall, offset) = parse_timestamp(value.as_str()?)?;
            let utc = match offset {
                Some(offset) => wall
                    .checked_sub_offset(offset)
                    .ok_or_else(|| FromSqlError::Other("timestamp out of range".into()))?,
                None => wall,
            };
            return Ok(utc.and_utc());
        }

        NaiveDateTime::column_result(value).map(|dt| Utc.from_utc_datetime(&dt))
    }
}

/// RFC3339 ("YYYY-MM-DD HH:MM:SS.SSS[+-]HH[:MM]") into `DateTime<Local>`.
impl FromSql for DateTime<Local> {
    #[inline]
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let utc_dt = DateTime::<Utc>::column_result(value)?;
        Ok(utc_dt.with_timezone(&Local))
    }
}

impl FromSql for Duration {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Interval { months, days, nanos } => {
                let days = days + (months * 30);
                let (additional_seconds, nanos) = nanos.div_mod_floor(&NANOS_PER_SECOND);
                let seconds = additional_seconds + (i64::from(days) * 24 * 3600);

                match nanos.try_into() {
                    Ok(nanos) => {
                        if let Some(duration) = Self::new(seconds, nanos) {
                            Ok(duration)
                        } else {
                            Err(FromSqlError::Other("Invalid duration".into()))
                        }
                    }
                    Err(err) => Err(FromSqlError::Other(format!("Invalid duration: {err}").into())),
                }
            }
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

const SECONDS_PER_DAY: i64 = 24 * 3600;
const NANOS_PER_SECOND: i64 = 1_000_000_000;

impl ToSql for Duration {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        let days = self
            .num_days()
            .try_into()
            .map_err(|err| crate::Error::ToSqlConversionFailure(Box::new(err)))?;
        let nanos = (self.num_seconds() % SECONDS_PER_DAY) * NANOS_PER_SECOND + i64::from(self.subsec_nanos());
        Ok(ToSqlOutput::Owned(Value::Interval { months: 0, days, nanos }))
    }
}

#[cfg(test)]
mod test {
    use crate::{
        Connection, Result,
        types::{FromSql, FromSqlError, ToSql, ToSqlOutput, ValueRef, binding_unsupported_value, value_ref_from_value},
    };
    use chrono::{DateTime, Duration, Local, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, TimeZone, Utc};

    fn checked_memory_handle() -> Result<Connection> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE foo (d DATE, t Text, i INTEGER, f FLOAT, b TIMESTAMP, tt time)")?;
        Ok(db)
    }

    #[test]
    fn test_naive_time() -> Result<()> {
        let db = checked_memory_handle()?;
        let time = NaiveTime::from_hms_micro_opt(23, 56, 4, 12_345).unwrap();
        db.execute("INSERT INTO foo (tt) VALUES (?)", [time])?;

        let s: String = db.query_row("SELECT tt FROM foo", [], |r| r.get(0))?;
        assert_eq!("23:56:04.012345", s);
        let t: NaiveTime = db.query_row("SELECT tt FROM foo", [], |r| r.get(0))?;
        assert_eq!(time, t);
        Ok(())
    }

    #[test]
    fn test_naive_date() -> Result<()> {
        let db = checked_memory_handle()?;
        let date = NaiveDate::from_ymd_opt(2016, 2, 23).unwrap();
        db.execute("INSERT INTO foo (d) VALUES (?)", [date])?;

        let s: String = db.query_row("SELECT d FROM foo", [], |r| r.get(0))?;
        assert_eq!("2016-02-23", s);
        let t: NaiveDate = db.query_row("SELECT d FROM foo", [], |r| r.get(0))?;
        assert_eq!(date, t);
        Ok(())
    }

    #[test]
    fn test_naive_date_time() -> Result<()> {
        let db = checked_memory_handle()?;
        let date = NaiveDate::from_ymd_opt(2016, 2, 23).unwrap();
        let time = NaiveTime::from_hms_opt(23, 56, 4).unwrap();
        let dt = NaiveDateTime::new(date, time);

        db.execute("INSERT INTO foo (b) VALUES (?)", [dt])?;

        let s: String = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!("2016-02-23 23:56:04", s);
        let v: NaiveDateTime = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!(dt, v);

        db.execute(
            "UPDATE foo set b = strftime(cast(b as datetime), '%Y-%m-%d %H:%M:%S')",
            [],
        )?; // "YYYY-MM-DD HH:MM:SS"
        let hms: NaiveDateTime = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!(dt, hms);
        Ok(())
    }

    #[test]
    fn test_naive_temporal_from_text() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let date = NaiveDate::from_ymd_opt(2016, 2, 23).unwrap();
        let time = NaiveTime::from_hms_micro_opt(12, 34, 56, 123_456).unwrap();
        let sql = "SELECT ?::VARCHAR";

        assert_eq!(date, db.query_row(sql, ["2016-02-23"], |r| r.get::<_, NaiveDate>(0))?);
        for (text, expected) in [
            ("12:34", NaiveTime::from_hms_opt(12, 34, 0).unwrap()),
            ("12:34:56", NaiveTime::from_hms_opt(12, 34, 56).unwrap()),
            ("12:34:56.123456", time),
        ] {
            assert_eq!(expected, db.query_row(sql, [text], |r| r.get::<_, NaiveTime>(0))?);
        }

        for text in ["2016-02-23 12:34:56.123456000", "2016-02-23T12:34:56.123456"] {
            let value = ValueRef::Text(text.as_bytes());
            assert_eq!(NaiveDate::column_result(value).unwrap(), date);
            assert_eq!(NaiveTime::column_result(value).unwrap(), time);
            assert_eq!(NaiveDateTime::column_result(value).unwrap(), date.and_time(time));
        }
        Ok(())
    }

    #[test]
    fn test_date_text_matches_duckdb_timestamp_cast() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let (text, native): (NaiveDateTime, NaiveDateTime) =
            db.query_row("SELECT '2016-02-23', '2016-02-23'::TIMESTAMP", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
        assert_eq!(text, native);
        Ok(())
    }

    #[test]
    fn test_naive_datetime_keeps_wall_time() {
        let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        for text in [
            "2024-01-01 12:00:00.100+02:00",
            "2024-01-01 12:00:00.1000+0200",
            "2024-01-01 12:00:00.1\u{2212}02:00",
            "2024-01-01 12:00:00.1+02",
            "2024-01-01T12:00:00.100000+02:00",
            "2024-01-01 12:00:00.1Z",
        ] {
            let actual = NaiveDateTime::column_result(ValueRef::Text(text.as_bytes())).unwrap();
            assert_eq!(actual, date.and_hms_milli_opt(12, 0, 0, 100).unwrap(), "{text}");
        }
    }

    #[test]
    fn test_malformed_chrono_text() {
        for text in [
            "",
            "bad",
            "123456789é",
            "2016-02-2312:34:56",
            "2016-02-23 12:34:56junk",
            "2024-01-01 12:00:00.000+24:00",
        ] {
            let value = ValueRef::Text(text.as_bytes());
            assert!(
                matches!(NaiveDateTime::column_result(value), Err(FromSqlError::Other(_))),
                "{text:?}"
            );
            assert!(NaiveDate::column_result(value).is_err());
            assert!(NaiveTime::column_result(value).is_err());
        }
        let error = NaiveDateTime::column_result(ValueRef::Text(b"\xff")).unwrap_err();
        assert!(matches!(error, FromSqlError::Other(err) if err.is::<std::str::Utf8Error>()));
    }

    #[test]
    fn test_naive_date_time_before_epoch() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let expected = NaiveDateTime::parse_from_str("1969-12-31 23:59:59.5", "%F %T%.f").unwrap();
        for ty in ["TIMESTAMP_MS", "TIMESTAMP", "TIMESTAMP_NS"] {
            let sql = format!("SELECT '1969-12-31 23:59:59.5'::{ty}");
            let v: NaiveDateTime = db.query_row(&sql, [], |r| r.get(0))?;
            assert_eq!(expected, v, "{ty}");
        }

        let utc: DateTime<Utc> = db.query_row("SELECT TIMESTAMP '1900-01-01 00:00:00.000001'", [], |r| r.get(0))?;
        assert_eq!("1900-01-01 00:00:00.000001 UTC", utc.to_string());
        Ok(())
    }

    #[test]
    fn test_date_time_utc() -> Result<()> {
        let db = checked_memory_handle()?;
        let date = NaiveDate::from_ymd_opt(2016, 2, 23).unwrap();
        let time = NaiveTime::from_hms_milli_opt(23, 56, 4, 789).unwrap();
        let dt = NaiveDateTime::new(date, time);
        let utc = Utc.from_utc_datetime(&dt);

        db.execute("INSERT INTO foo (b) VALUES (?)", [utc])?;

        let s: String = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!("2016-02-23 23:56:04.789", s);

        let v1: DateTime<Utc> = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!(utc, v1);

        let v2: DateTime<Utc> = db.query_row("SELECT '2016-02-23 23:56:04.789'", [], |r| r.get(0))?;
        assert_eq!(utc, v2);

        let v3: DateTime<Utc> = db.query_row("SELECT '2016-02-23 23:56:04'", [], |r| r.get(0))?;
        assert_eq!(utc - Duration::try_milliseconds(789).unwrap(), v3);

        let v4: DateTime<Utc> = db.query_row("SELECT '2016-02-23 23:56:04.789+00:00'", [], |r| r.get(0))?;
        assert_eq!(utc, v4);
        Ok(())
    }

    #[test]
    fn test_date_time_text_offsets() -> Result<()> {
        let db = Connection::open_in_memory()?;
        for (text, expected) in [
            ("2024-01-01 00:00:00.000+05:30", "2023-12-31T18:30:00Z"),
            ("2024-01-01 23:59:59.999999-02:00", "2024-01-02T01:59:59.999999Z"),
            ("2024-01-02T03:59:59+02:00", "2024-01-02T01:59:59Z"),
            ("2024-01-01 12:00:00.0000+0200", "2024-01-01T10:00:00Z"),
            ("2024-01-01 12:00:00.1\u{2212}02:00", "2024-01-01T14:00:00.1Z"),
            ("2024-01-01", "2024-01-01T00:00:00Z"),
            ("2024-01-01 12:00:00+00", "2024-01-01T12:00:00Z"),
            ("2024-01-01 04:00:00.12-08", "2024-01-01T12:00:00.12Z"),
            ("2024-01-01T12:00:00Z", "2024-01-01T12:00:00Z"),
            ("2024-01-01\t12:00:00+02:00", "2024-01-01T10:00:00Z"),
            ("2024- 1-01 12:00:00", "2024-01-01T12:00:00Z"),
            ("2024-01-01 12:00:00.123456", "2024-01-01T12:00:00.123456Z"),
            ("2024-01-01T12:00:00.123456789", "2024-01-01T12:00:00.123456789Z"),
        ] {
            let (utc, local): (DateTime<Utc>, DateTime<Local>) =
                db.query_row("SELECT ?::VARCHAR", [text], |r| Ok((r.get(0)?, r.get(0)?)))?;
            assert_eq!(utc, expected.parse::<DateTime<Utc>>().unwrap(), "{text}");
            assert_eq!(local, utc, "{text}");
            assert_eq!(local.offset(), utc.with_timezone(&Local).offset(), "{text}");
        }

        for text in [
            "2024-01-01 12:00:00.000+24:00",
            "2024-01-01 12:00:00.000+02:99",
            "2024-01-01 12:00:00.1\u{2212}24:00",
            "2024-01-0112:00:00.000+02:00",
            "2024-01-01 12:00:00+02:00junk",
            "+262142-12-31 23:59:59.9-0200",
        ] {
            assert!(
                DateTime::<Utc>::column_result(ValueRef::Text(text.as_bytes())).is_err(),
                "{text}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_timestamptz_cast_to_text() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let (typed, text): (DateTime<Utc>, DateTime<Utc>) = db.query_row(
            "SELECT t, t::VARCHAR FROM (SELECT TIMESTAMPTZ '2024-01-01 12:00:00.12+02:00' AS t)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!(text, typed);
        Ok(())
    }

    #[test]
    fn test_time_delta_roundtrip() {
        roundtrip_type(TimeDelta::new(3600, 0).unwrap());
        roundtrip_type(TimeDelta::new(3600, 1000).unwrap());
        roundtrip_type(TimeDelta::days(200_000));
    }

    #[test]
    fn test_time_delta() -> Result<()> {
        let db = checked_memory_handle()?;
        let td = TimeDelta::new(3600, 0).unwrap();

        let row: Result<TimeDelta> = db.query_row("SELECT ?", [td], |row| Ok(row.get(0)))?;

        assert_eq!(row.unwrap(), td);

        Ok(())
    }

    #[test]
    fn test_time_delta_adds_days_not_months() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let date: NaiveDate = db.query_row("SELECT DATE '2024-01-31' + ?", [TimeDelta::days(30)], |row| row.get(0))?;
        assert_eq!(NaiveDate::from_ymd_opt(2024, 3, 1).unwrap(), date);
        Ok(())
    }

    #[test]
    fn test_time_delta_out_of_range() {
        for days in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
            let overflow = TimeDelta::days(days);
            assert!(matches!(
                overflow.to_sql(),
                Err(crate::Error::ToSqlConversionFailure(_))
            ));
        }
    }

    #[test]
    fn test_time_delta_negative_remainder() {
        let duration = TimeDelta::days(-30) - TimeDelta::nanoseconds(1_000_000_001);
        assert_eq!(
            ToSqlOutput::Owned(crate::types::Value::Interval {
                months: 0,
                days: -30,
                nanos: -1_000_000_001,
            }),
            duration.to_sql().unwrap()
        );
        roundtrip_type(duration);
    }

    fn roundtrip_type<T: FromSql + ToSql + Eq + std::fmt::Debug>(td: T) {
        let sqled = td.to_sql().unwrap();
        let value = match sqled {
            ToSqlOutput::Borrowed(v) => v,
            ToSqlOutput::Owned(ref v) => value_ref_from_value(v, binding_unsupported_value).unwrap(),
        };
        let reversed = FromSql::column_result(value).unwrap();

        assert_eq!(td, reversed);
    }

    #[test]
    fn test_date_time_local() -> Result<()> {
        let db = checked_memory_handle()?;
        let date = NaiveDate::from_ymd_opt(2016, 2, 23).unwrap();
        let time = NaiveTime::from_hms_milli_opt(23, 56, 4, 789).unwrap();
        let dt = NaiveDateTime::new(date, time);
        let local = Local.from_local_datetime(&dt).single().unwrap();

        db.execute("INSERT INTO foo (b) VALUES (?)", [local])?;

        let s: String = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!(DateTime::<Utc>::from(local).format("%F %T%.f").to_string(), s);

        let v: DateTime<Local> = db.query_row("SELECT b FROM foo", [], |r| r.get(0))?;
        assert_eq!(local, v);
        Ok(())
    }

    #[test]
    fn test_duckdb_datetime_functions() -> Result<()> {
        let db = checked_memory_handle()?;
        let result: Result<NaiveDate> = db.query_row("SELECT CURRENT_DATE", [], |r| r.get(0));
        assert!(result.is_ok());
        let result: Result<NaiveDateTime> = db.query_row("SELECT CURRENT_TIMESTAMP", [], |r| r.get(0));
        assert!(result.is_ok());
        let result: Result<DateTime<Utc>> = db.query_row("SELECT CURRENT_TIMESTAMP", [], |r| r.get(0));
        assert!(result.is_ok());
        let result: Result<NaiveTime> = db.query_row("SELECT CURRENT_TIME", [], |r| r.get(0));
        assert!(result.is_ok());
        Ok(())
    }

    #[test]
    fn test_naive_date_time_param() -> Result<()> {
        let db = checked_memory_handle()?;
        let fixed_time = NaiveDateTime::parse_from_str("2023-01-01 12:00:00", "%Y-%m-%d %H:%M:%S").unwrap();
        let result: Result<bool> = db.query_row(
            "SELECT 1 WHERE ?::TIMESTAMP BETWEEN (TIMESTAMP '2023-01-01 11:59:00') AND (TIMESTAMP '2023-01-01 12:01:00')",
            [fixed_time],
            |r| r.get(0),
        );
        assert!(result.is_ok());
        Ok(())
    }

    #[test]
    fn test_date_time_param() -> Result<()> {
        let db = checked_memory_handle()?;
        let fixed_time = Utc.with_ymd_and_hms(2023, 1, 1, 12, 0, 0).unwrap();
        let result: Result<bool> = db.query_row(
            "SELECT 1 WHERE ?::TIMESTAMPTZ BETWEEN (TIMESTAMPTZ '2023-01-01 11:59:00+00:00') AND (TIMESTAMPTZ '2023-01-01 12:01:00+00:00')",
            [fixed_time],
            |r| r.get(0),
        );
        assert!(result.is_ok());
        Ok(())
    }

    #[test]
    fn test_lenient_parse_timezone() {
        for text in ["1970-01-01T00:00:00Z", "1970-01-01T00:00:00+00"] {
            let actual = DateTime::<Utc>::column_result(ValueRef::Text(text.as_bytes())).unwrap();
            assert_eq!(actual, DateTime::UNIX_EPOCH, "{text}");
        }
    }
}
