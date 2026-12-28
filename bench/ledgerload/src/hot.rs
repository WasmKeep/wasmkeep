//! Each writer has one outstanding operation. In queued mode a single
//! dispatcher sends only the adjacent writes already waiting for this actor.
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Args, ValueEnum};
use tokio::task::JoinSet;

use super::batch::{MAX_BYTES, MAX_IDS, parse_ids, valid_id};
use super::{Common, Log, actor_path, log_line, now, retrying};

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq)]
enum Mode {
    Single,
    Prefilled,
    Queued,
}

#[derive(Args)]
pub(super) struct Options {
    #[command(flatten)]
    common: Common,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, default_value_t = 1)]
    writers: usize,
    /// Follow each write with one GET per logical ID.
    #[arg(long)]
    half_reads: bool,
    #[arg(long, default_value_t = 60)]
    duration: u64,
    #[arg(long = "gen", default_value = "g0")]
    generator: String,
    #[arg(long)]
    log: std::path::PathBuf,
}

struct Job {
    writer: usize,
    since: Instant,
    // Empty for a read. Only a prefilled writer submits more than one.
    ids: Vec<String>,
    reads_left: usize,
}

fn take(queue: &mut VecDeque<Job>, mode: Mode) -> Vec<Job> {
    let first = queue.pop_front().unwrap();
    let mut bytes = first.ids.first().map_or(0, String::len);
    let mut jobs = vec![first];
    if mode == Mode::Queued && bytes > 0 {
        while jobs.len() < MAX_IDS {
            let Some(id) = queue.front().and_then(|j| j.ids.first()) else {
                break;
            };
            bytes += 1 + id.len();
            if bytes > MAX_BYTES {
                break;
            }
            jobs.push(queue.pop_front().unwrap());
        }
    }
    jobs
}

// Match by ID before logging even one result. Reject truncated, extra,
// duplicated and foreign answers, including duplicate sequence numbers.
fn sequences(ids: &[&str], body: &str) -> Option<Vec<u64>> {
    let mut result = vec![0; ids.len()];
    for line in body.lines() {
        let (seq, id) = line.split_once(' ')?;
        let seq = seq.parse().ok()?;
        let index = ids.iter().position(|&expected| id == expected)?;
        if seq == 0 || result[index] != 0 || result.contains(&seq) {
            return None;
        }
        result[index] = seq;
    }
    (!result.contains(&0)).then_some(result)
}

struct Client {
    opts: Options,
    actor: String,
    log: Log,
}

struct Answer {
    jobs: Vec<Job>,
    sent: Instant,
    done: Instant,
    timeouts: usize,
    ok: bool,
}

impl Client {
    async fn send(self: Arc<Self>, jobs: Vec<Job>, node: usize) -> Answer {
        let sent = Instant::now();
        let actor = &self.actor;
        let common = &self.opts.common;
        let list = jobs
            .iter()
            .flat_map(|j| &j.ids)
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        let read = list.is_empty();
        let single = self.opts.mode == Mode::Single;
        let suffix = if single { "" } else { "-batch" };
        let endpoint = if read {
            "head".to_owned()
        } else {
            assert!(parse_ids(&list).is_some());
            log_line(
                &self.log,
                &format!("sent{suffix} {:.6} {actor} {list}", now()),
            );
            if single {
                format!("op?id={list}")
            } else {
                format!("batch?ids={list}")
            }
        };
        let path = actor_path(common, actor, &endpoint);
        let mut timeouts = 0;
        let mut error = |reason: &str| {
            timeouts += usize::from(reason == "timeout");
            let id = if read { "GET" } else { &list };
            log_line(
                &self.log,
                &format!("err {:.6} {actor} {id} {reason}", now()),
            );
        };
        let reply = retrying(
            common,
            node,
            if read { "GET" } else { "POST" },
            &path,
            &mut error,
        )
        .await;
        let ok = match reply {
            Ok((200, body)) if read => body.trim().parse::<u64>().is_ok(),
            Ok((200, body)) => {
                let seqs = if single {
                    body.trim()
                        .parse::<u64>()
                        .ok()
                        .filter(|n| *n > 0)
                        .map(|n| vec![n])
                } else {
                    sequences(&list.split(',').collect::<Vec<_>>(), &body)
                };
                if let Some(seqs) = seqs {
                    let numbers = seqs
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(",");
                    log_line(
                        &self.log,
                        &format!("ack{suffix} {:.6} {actor} {list} {numbers}", now()),
                    );
                    true
                } else {
                    error("bad-reply");
                    false
                }
            }
            Ok((status, _)) => {
                error(&format!("refused-{status}"));
                false
            }
            Err(()) => false,
        };
        Answer {
            jobs,
            sent,
            done: Instant::now(),
            timeouts,
            ok,
        }
    }
}

#[derive(Default)]
struct Stats {
    writes: Vec<u128>,
    reads: Vec<u128>,
    waits: Vec<u128>,
    batches: [usize; MAX_IDS],
    timeouts: usize,
    failures: usize,
}

impl Stats {
    fn report(mut self, elapsed: Duration) {
        println!(
            "seconds,confirmed,reads,ids_s,timeouts,failures,b1,b2,b3,b4,b5,b6,b7,b8,b9,b10,write_p50_ms,write_p99_ms,read_p50_ms,read_p99_ms,queue_p50_ms,queue_p99_ms"
        );
        let seconds = elapsed.as_secs_f64();
        let n = self.writes.len();
        print!(
            "{seconds:.6},{n},{},{:.4},{},{}",
            self.reads.len(),
            n as f64 / seconds,
            self.timeouts,
            self.failures
        );
        for count in self.batches {
            print!(",{count}")
        }
        for samples in [&mut self.writes, &mut self.reads, &mut self.waits] {
            samples.sort_unstable();
            for p in [50, 99] {
                if samples.is_empty() {
                    print!(",");
                } else {
                    let i = (p * samples.len()).div_ceil(100) - 1;
                    print!(",{:.3}", samples[i] as f64 / 1000.0);
                }
            }
        }
        println!();
    }
}

pub(super) async fn run(opts: Options) {
    assert_eq!(opts.common.actors, 1, "hot requires --actors 1");
    // At most 64 outstanding jobs, each with at most 1024 bytes of IDs.
    assert!((1..=64).contains(&opts.writers) && opts.duration > 0);
    let actor = format!("{}0", opts.common.actor_prefix);
    let prefix = format!("{}-{actor}", opts.generator);
    let size = if opts.mode == Mode::Prefilled {
        MAX_IDS
    } else {
        1
    };
    assert!(
        valid_id(&prefix) && (prefix.len() + 22) * size <= MAX_BYTES && prefix.len() + 21 <= 128
    );
    let log = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&opts.log)
        .unwrap();
    let client = Arc::new(Client {
        opts,
        actor,
        log: Arc::new(std::sync::Mutex::new(log)),
    });
    let opts = &client.opts;
    let mut queue = VecDeque::new();
    let mut running = JoinSet::new();
    let mut stats = Stats::default();
    let mut next = 0_u64;
    let mut submit = |queue: &mut VecDeque<Job>, writer, reads_left| {
        let mut ids = Vec::new();
        if reads_left == 0 {
            for _ in 0..size {
                next += 1;
                ids.push(format!("{prefix}-{next}"));
            }
        }
        queue.push_back(Job {
            writer,
            since: Instant::now(),
            ids,
            reads_left,
        });
    };
    let start = Instant::now();
    let end = start + Duration::from_secs(opts.duration);
    let mut started = 0;
    let mut node = 0;
    let mut dispatch = |queue: &mut VecDeque<Job>, running: &mut JoinSet<Answer>| {
        if !queue.is_empty() && (opts.mode != Mode::Queued || running.is_empty()) {
            let jobs = take(queue, opts.mode);
            running.spawn(client.clone().send(jobs, node));
            node += 1;
        }
    };
    loop {
        // Stagger writers by 1 ms. Start the first immediately.
        let due = start + Duration::from_millis(started as u64);
        if started < opts.writers && Instant::now() >= due {
            submit(&mut queue, started, 0);
            started += 1;
            dispatch(&mut queue, &mut running);
        }
        if running.is_empty() {
            break;
        }
        let answer = tokio::select! {
            () = tokio::time::sleep_until(due.into()), if started < opts.writers => continue,
            result = running.join_next() => result.unwrap().unwrap(),
        };
        // Dispatch only those already waiting. Waking the previous
        // writers first would let them join the group behind themselves.
        dispatch(&mut queue, &mut running);
        stats.timeouts += answer.timeouts;
        let n: usize = answer.jobs.iter().map(|j| j.ids.len()).sum();
        if !answer.ok {
            stats.failures += 1;
        } else if n > 0 {
            stats.batches[n - 1] += 1;
        }
        for job in answer.jobs {
            let elapsed = (answer.done - job.since).as_micros();
            if answer.ok {
                if job.ids.is_empty() {
                    stats.reads.push(elapsed);
                }
                for _ in &job.ids {
                    stats.writes.push(elapsed);
                    stats.waits.push((answer.sent - job.since).as_micros());
                }
            }
            // Drain each complete cycle, including its matching reads.
            let reads = if opts.half_reads && !job.ids.is_empty() {
                size
            } else {
                job.reads_left.saturating_sub(1)
            };
            if reads > 0 || Instant::now() < end {
                submit(&mut queue, job.writer, reads);
                dispatch(&mut queue, &mut running);
            }
        }
    }
    stats.report(start.elapsed());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: &str) -> Job {
        Job {
            writer: 0,
            ids: if id.is_empty() {
                vec![]
            } else {
                vec![id.to_owned()]
            },
            since: Instant::now(),
            reads_left: usize::from(id.is_empty()),
        }
    }

    #[test]
    fn reads_and_limits_stop_a_group() {
        let mut queue = VecDeque::from([job("a"), job("b"), job(""), job("c")]);
        assert_eq!(take(&mut queue, Mode::Queued).len(), 2);
        assert!(take(&mut queue, Mode::Queued)[0].ids.is_empty());
        assert_eq!(queue[0].ids, ["c"]);
        let mut queue = (0..11).map(|i| job(&i.to_string())).collect();
        assert_eq!(take(&mut queue, Mode::Queued).len(), 10);
        assert_eq!(queue.len(), 1);
        let mut queue = (0..10).map(|i| job(&format!("{i:0128}"))).collect();
        assert_eq!(take(&mut queue, Mode::Queued).len(), 7);
        assert_eq!(queue.len(), 3);
    }

    #[test]
    fn validate_every_result_by_id_or_confirm_nothing() {
        let ids = ["x", "y"];
        assert_eq!(sequences(&ids, "2 y\n1 x\n"), Some(vec![1, 2]));
        for body in [
            "1 x",
            "1 x\n2 x",
            "1 x\n2 z",
            "1 x\n1 y",
            "0 x\n1 y",
            "1 x\n2 y\n3 z",
        ] {
            assert_eq!(sequences(&ids, body), None);
        }
    }
}
