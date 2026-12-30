use std::time::{SystemTime, UNIX_EPOCH};

const DAY_SECONDS: i64 = 86_400;
const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Utc {
    epochs: i64,
}

struct Date {
    year: i64,
    month: i64,
    day: i64,
}

impl Date {
    fn of(days: i64) -> Self {
        let days = days + 719_468;
        let era = days.div_euclid(146_097);
        let day_of_era = days.rem_euclid(146_097);
        let year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let shifted = (5 * day_of_year + 2) / 153;
        let month = (shifted + 2) % 12 + 1;
        Self {
            year: era * 400 + year_of_era + i64::from(month <= 2),
            month,
            day: day_of_year - (153 * shifted + 2) / 5 + 1,
        }
    }
}

impl Utc {
    pub fn now() -> Self {
        let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
        Self {
            epochs: elapsed.map_or(0, |elapsed| elapsed.as_secs() as i64),
        }
    }

    pub fn at(epochs: i64) -> Self {
        Self { epochs }
    }

    fn date(self) -> Date {
        Date::of(self.epochs.div_euclid(DAY_SECONDS))
    }

    fn time(self) -> [i64; 3] {
        let seconds = self.epochs.rem_euclid(DAY_SECONDS);
        [seconds / 3600, seconds / 60 % 60, seconds % 60]
    }

    pub fn day_stamp(self) -> String {
        let Date { year, month, day } = self.date();
        format!("{year:04}{month:02}{day:02}")
    }

    pub fn stamp(self) -> String {
        let [hours, minutes, seconds] = self.time();
        format!("{}T{hours:02}{minutes:02}{seconds:02}Z", self.day_stamp())
    }

    pub fn spelled(self) -> String {
        let Date { year, month, day } = self.date();
        let [hours, minutes, seconds] = self.time();
        format!("{year:04}-{month:02}-{day:02} {hours:02}:{minutes:02}:{seconds:02}")
    }

    pub fn dated(self) -> String {
        let Date { year, month, day } = self.date();
        let [hours, minutes, seconds] = self.time();
        let weekday = DAYS[self.epochs.div_euclid(DAY_SECONDS).rem_euclid(7) as usize];
        let month = MONTHS[month as usize - 1];
        format!("{weekday}, {day:02} {month} {year:04} {hours:02}:{minutes:02}:{seconds:02} GMT")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_moments_are_written_like_the_c_library() {
        let moment = Utc::at(1_369_353_600);
        assert_eq!(moment.stamp(), "20130524T000000Z");
        assert_eq!(moment.dated(), "Fri, 24 May 2013 00:00:00 GMT");
        let leap = Utc::at(1_709_251_199);
        assert_eq!(leap.stamp(), "20240229T235959Z");
        assert_eq!(leap.dated(), "Thu, 29 Feb 2024 23:59:59 GMT");
        assert_eq!(Utc::at(0).dated(), "Thu, 01 Jan 1970 00:00:00 GMT");
    }
}
