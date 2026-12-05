use chrono::{DateTime, Datelike, FixedOffset, Timelike, Utc};
use qsuite_core::{CALENDAR_START_DATE, TradeDate};

const BEIJING_UTC_OFFSET_SECS: i32 = 8 * 3600;
const MARKET_CLOSE_HOUR: u32 = 15;
const MARKET_CLOSE_MINUTE: u32 = 30;

pub fn resolve_cutoff_date(
    now_utc: DateTime<Utc>,
    include_today: bool,
    until: Option<TradeDate>,
) -> Result<TradeDate, String> {
    let offset = FixedOffset::east_opt(BEIJING_UTC_OFFSET_SECS).expect("valid Beijing offset");
    let beijing = now_utc.with_timezone(&offset);
    let today = TradeDate::from_ymd(beijing.year(), beijing.month() as u8, beijing.day() as u8)
        .map_err(|e| e.to_string())?;
    let max_allowed = if include_today {
        if (beijing.hour(), beijing.minute()) < (MARKET_CLOSE_HOUR, MARKET_CLOSE_MINUTE) {
            return Err(format!(
                "--include-today requires >= {MARKET_CLOSE_HOUR}:{MARKET_CLOSE_MINUTE:02} Asia/Shanghai time"
            ));
        }
        today
    } else {
        today.prev_day().map_err(|e| e.to_string())?
    };
    match until {
        Some(u) if u < CALENDAR_START_DATE => {
            Err(format!("--until {u} precedes {CALENDAR_START_DATE}"))
        }
        Some(u) if u > max_allowed => Err(format!("--until {u} exceeds maximum {max_allowed}")),
        _ => Ok(until.unwrap_or(max_allowed)),
    }
}
