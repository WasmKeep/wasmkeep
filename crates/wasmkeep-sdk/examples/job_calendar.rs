//! Batch driver for scripts/test-job-calendar.py. No system time is used.

use std::collections::BTreeMap;
use std::io::{self, BufRead, Read};
use wasmkeep_sdk::jobs::{Cron, Zone};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut zones = BTreeMap::new();
    for line in io::stdin().lock().lines() {
        let line = line?;
        let mut parts = line.splitn(3, ' ');
        let path = parts.next().ok_or("missing zone")?;
        let at: i64 = parts.next().ok_or("missing time")?.parse()?;
        let cron = Cron::parse(parts.next().ok_or("missing schedule")?)?;
        if !zones.contains_key(path) {
            let mut data = Vec::new();
            std::fs::File::open(path)?
                .take(Zone::MAX_BYTES as u64 + 1)
                .read_to_end(&mut data)?;
            let zone = Zone::from_tzif(&data).map_err(|e| format!("{path}: {e}"))?;
            zones.insert(path.to_owned(), zone);
        }
        let zone = &zones[path];
        let next = cron.next(zone, at).ok_or("no next occurrence")?;
        let last = cron
            .latest(zone, i64::MIN, at)
            .ok_or("no previous occurrence")?;
        println!("{next} {last}");
    }
    Ok(())
}
