//! Minimal local calendar time for replication project schedules (daily windows in the
//! server's time zone). Just what the scheduler needs: a date, minutes past midnight, the
//! next/previous day, and "now" in local time (from the C library, so `TZ` is honoured).

use std::fmt;

/// Seconds since the Unix epoch (0 if the clock is before it).
pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A calendar day, as days since 1970-01-01.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(i64);

impl Date {
    pub fn from_ymd(y: i64, m: u32, d: u32) -> Self {
        // Howard Hinnant's days_from_civil.
        let y = if m <= 2 { y - 1 } else { y };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let m = m as i64;
        let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        Self(era * 146_097 + doe - 719_468)
    }

    pub fn ymd(self) -> (i64, u32, u32) {
        // Howard Hinnant's civil_from_days.
        let z = self.0 + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
        (yoe + era * 400 + i64::from(m <= 2), m, d)
    }

    pub fn succ(self) -> Self {
        Self(self.0 + 1)
    }

    pub fn pred(self) -> Self {
        Self(self.0 - 1)
    }

    /// This day at `minute` minutes past midnight.
    pub fn at(self, minute: u32) -> DateTime {
        DateTime { date: self, minute }
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d) = self.ymd();
        write!(f, "{y:04}-{m:02}-{d:02}")
    }
}

/// A local wall-clock time with minute precision. Orders by date, then time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    pub date: Date,
    /// Minutes past midnight, `0..1440`.
    pub minute: u32,
}

impl DateTime {
    /// The current local time.
    pub fn now_local() -> Self {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        Self::local_from_unix(secs)
    }

    #[cfg(unix)]
    fn local_from_unix(secs: i64) -> Self {
        let t = secs as libc::time_t;
        // SAFETY: `tm` is plain old data and `localtime_r` only writes into it.
        let mut tm: libc::tm = unsafe { std::mem::zeroed() };
        if unsafe { libc::localtime_r(&t, &mut tm) }.is_null() {
            return Self::utc_from_unix(secs);
        }
        Date::from_ymd(
            tm.tm_year as i64 + 1900,
            (tm.tm_mon + 1) as u32,
            tm.tm_mday as u32,
        )
        .at((tm.tm_hour * 60 + tm.tm_min) as u32)
    }

    #[cfg(not(unix))]
    fn local_from_unix(secs: i64) -> Self {
        Self::utc_from_unix(secs)
    }

    fn utc_from_unix(secs: i64) -> Self {
        Date(secs.div_euclid(86_400)).at((secs.rem_euclid(86_400) / 60) as u32)
    }

    /// Parse `YYYY-MM-DD HH:MM` (tests and fixtures).
    pub fn parse(s: &str) -> Option<Self> {
        let (date, time) = s.trim().split_once(' ')?;
        let mut d = date.splitn(3, '-');
        let (y, m, day) = (
            d.next()?.parse().ok()?,
            d.next()?.parse().ok()?,
            d.next()?.parse().ok()?,
        );
        let (h, min) = time.split_once(':')?;
        let (h, min): (u32, u32) = (h.parse().ok()?, min.parse().ok()?);
        (h < 24 && min < 60 && (1..=12).contains(&m) && (1..=31).contains(&day))
            .then(|| Date::from_ymd(y, m, day).at(h * 60 + min))
    }
}

impl fmt::Display for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {:02}:{:02}",
            self.date,
            self.minute / 60,
            self.minute % 60
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_dates_roundtrip() {
        assert_eq!(Date::from_ymd(1970, 1, 1), Date(0));
        assert_eq!(Date::from_ymd(2000, 3, 1).to_string(), "2000-03-01");
        assert_eq!(Date::from_ymd(2024, 2, 28).succ().to_string(), "2024-02-29");
        assert_eq!(
            Date::from_ymd(2026, 12, 31).succ().to_string(),
            "2027-01-01"
        );
        assert_eq!(Date::from_ymd(2026, 3, 1).pred().to_string(), "2026-02-28");
        for days in -800_000..800_000i64 {
            let d = Date(days);
            let (y, m, dd) = d.ymd();
            assert_eq!(Date::from_ymd(y, m, dd), d);
        }
    }

    #[test]
    fn date_times() {
        let t = DateTime::parse("2026-12-02 23:05").unwrap();
        assert_eq!(t.to_string(), "2026-12-02 23:05");
        assert!(t < DateTime::parse("2026-12-03 00:00").unwrap());
        assert!(DateTime::parse("2026-12-02 24:00").is_none());
        assert_eq!(
            DateTime::utc_from_unix(1_764_633_600 + 3_660).to_string(),
            "2025-12-02 01:01"
        );
    }
}
