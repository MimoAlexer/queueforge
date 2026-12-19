use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    env, fs,
    io::{self, Read, Write},
};
const HELP: &str = "queueforge TRACE [--quantum N] [--window END] [--json]
Compare FIFO and fair-share on one processor. TRACE is a CSV file or - for stdin.
Header: id,tenant,arrival,service
N is a positive slice length (default 1). END is the exclusive fairness cutoff
(default halfway from first arrival to final completion, rounded up).
Wait includes time spent paused. Response measures time until first dispatch.";
#[derive(Clone, Debug)]
struct Job {
    id: String,
    tenant: String,
    arrival: u64,
    service: u64,
    left: u64,
    start: Option<u64>,
    end: u64,
}
impl Job {
    fn wait(&self) -> u64 {
        self.end - self.arrival - self.service
    }
    fn response(&self) -> u64 {
        self.start.unwrap() - self.arrival
    }
}
fn parse(s: &str) -> Result<Vec<Job>, String> {
    let mut lines = s.lines();
    if lines.next().map(str::trim) != Some("id,tenant,arrival,service") {
        return Err("expected header id,tenant,arrival,service".into());
    }
    let mut seen = HashSet::new();
    let mut jobs = vec![];
    let mut total = 0u64;
    for (i, l) in lines.enumerate() {
        let err = |reason: &str| format!("line {}: {reason}", i + 2);
        if l.trim().is_empty() {
            continue;
        }
        let f: Vec<_> = l.split(',').map(str::trim).collect();
        if f.len() != 4 {
            return Err(err("expected four fields"));
        }
        for name in &f[..2] {
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
            {
                return Err(err("invalid id or tenant"));
            }
        }
        if !seen.insert(f[0]) {
            return Err(err("duplicate id"));
        }
        let arrival = f[2].parse().map_err(|_| err("invalid arrival"))?;
        let service = f[3].parse().map_err(|_| err("invalid service"))?;
        if service == 0 {
            return Err(err("service must be positive"));
        }
        total = total.checked_add(service).ok_or(err("service overflow"))?;
        jobs.push(Job {
            id: f[0].into(),
            tenant: f[1].into(),
            arrival,
            service,
            left: service,
            start: None,
            end: 0,
        })
    }
    jobs.sort_by_key(|j| j.arrival);
    let last = jobs.last().ok_or("empty workload")?;
    last.arrival
        .checked_add(total)
        .ok_or("timeline exceeds safe range")?;
    Ok(jobs)
}
struct Report {
    jobs: Vec<Job>,
    busy: u64,
    end: u64,
    window: u64,
    shares: BTreeMap<String, u64>,
    slices: u64,
}
fn admit(
    jobs: &[Job],
    next: &mut usize,
    now: u64,
    queues: &mut BTreeMap<String, VecDeque<usize>>,
    ring: &mut VecDeque<String>,
    fair: bool,
) {
    while *next < jobs.len() && jobs[*next].arrival <= now {
        let key = if fair {
            jobs[*next].tenant.as_str()
        } else {
            ""
        };
        let q = queues.entry(key.into()).or_default();
        if q.is_empty() {
            ring.push_back(key.into())
        }
        q.push_back(*next);
        *next += 1;
    }
}
fn simulate(input: &[Job], quantum: Option<u64>, window: u64) -> Report {
    let mut jobs = input.to_vec();
    let mut queues = BTreeMap::new();
    let mut ring = VecDeque::new();
    let (mut next, mut now, mut busy, mut idle, mut done, mut slices) = (0, 0, 0, 0, 0, 0);
    let mut shares: BTreeMap<_, _> = input
        .iter()
        .filter(|j| j.arrival < window)
        .map(|j| (j.tenant.clone(), 0))
        .collect();
    let mut area = 0u128;
    while done < jobs.len() {
        if ring.is_empty() {
            idle += jobs[next].arrival - now;
            now = jobs[next].arrival;
            admit(
                &jobs,
                &mut next,
                now,
                &mut queues,
                &mut ring,
                quantum.is_some(),
            );
        }
        let key = ring.pop_front().unwrap();
        let i = queues[&key][0];
        let j = &mut jobs[i];
        j.start.get_or_insert(now);
        let dt = j.left.min(quantum.unwrap_or(u64::MAX));
        if now < window {
            *shares.get_mut(&j.tenant).unwrap() += dt.min(window - now)
        }
        // Integrate waiting population, including arrivals inside the slice.
        area += (next - done - 1) as u128 * dt as u128;
        j.left -= dt;
        now += dt;
        busy += dt;
        slices += 1;
        let finished = j.left == 0;
        if finished {
            j.end = now;
            done += 1
        }
        // Keep the running job at the head during admission so its tenant
        // cannot get a second slot when a sibling arrives.
        let old = next;
        admit(
            &jobs,
            &mut next,
            now,
            &mut queues,
            &mut ring,
            quantum.is_some(),
        );
        for new in &jobs[old..next] {
            area += (now - new.arrival) as u128
        }
        let q = queues.get_mut(&key).unwrap();
        if finished {
            q.pop_front();
        }
        if !q.is_empty() {
            ring.push_back(key)
        }
    }
    assert_eq!(busy, input.iter().map(|j| j.service).sum::<u64>());
    assert_eq!(busy + idle, now);
    assert!(jobs
        .iter()
        .all(|j| j.left == 0 && j.start.unwrap() >= j.arrival && j.response() <= j.wait()));
    assert_eq!(area, jobs.iter().map(|j| j.wait() as u128).sum::<u128>());
    Report {
        jobs,
        busy,
        end: now,
        window,
        shares,
        slices,
    }
}
fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted[(sorted.len() * p - 1) / 100]
}
impl Report {
    fn render(&self, name: &str, json: bool) -> String {
        let mut waits: Vec<_> = self.jobs.iter().map(Job::wait).collect();
        waits.sort_unstable();
        let [p50, p95, p99, max] = [50, 95, 99, 100].map(|p| percentile(&waits, p));
        let response = self.jobs.iter().map(Job::response).max().unwrap();
        let util = self.busy as f64 / self.end as f64;
        let sum = self.shares.values().sum::<u64>() as f64;
        let squares = self
            .shares
            .values()
            .map(|&x| (x as f64).powi(2))
            .sum::<f64>();
        let fairness = sum * sum / (self.shares.len() as f64 * squares);
        let busy = self.busy;
        let end = self.end;
        let window = self.window;
        let slices = self.slices;
        if !json {
            return format!("{name:<10} {busy:>6} {end:>6} {:>7.2}% {p50:>6} {p95:>6} {p99:>6} {max:>6} {response:>9} {fairness:>8.4}\n  Service before tick {window}: {}\n",100.*util,self.shares.iter().map(|(k,v)|format!("{k}={v}")).collect::<Vec<_>>().join(", "));
        }
        let shares = self
            .shares
            .iter()
            .map(|(k, v)| format!(r#""{k}":{v}"#))
            .collect::<Vec<_>>()
            .join(",");
        let jobs=self.jobs.iter().map(|j|format!(r#"{{"id":"{}","tenant":"{}","arrival":{},"service":{},"start":{},"finish":{},"wait":{},"response":{}}}"#,j.id,j.tenant,j.arrival,j.service,j.start.unwrap(),j.end,j.wait(),j.response())).collect::<Vec<_>>().join(",");
        format!(
            r#"{{"policy":"{name}","busy":{busy},"end":{end},"slices":{slices},"utilization":{util},"wait":{{"p50":{p50},"p95":{p95},"p99":{p99},"max":{max}}},"max_response":{response},"window_end":{window},"jain":{fairness},"service_by_tenant":{{{shares}}},"jobs":[{jobs}]}}"#
        )
    }
}
fn run() -> Result<String, String> {
    let mut args = env::args().skip(1);
    let mut path = None;
    let (mut quantum, mut window, mut json) = (1u64, None, false);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--help" | "-h" => return Ok(format!("{HELP}\n")),
            "--json" => json = true,
            "--window" | "--quantum" => {
                let v = args
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .filter(|&x| x > 0)
                    .ok_or(format!("expected positive integer after {a}"))?;
                if a == "--window" {
                    window = Some(v)
                } else {
                    quantum = v
                }
            }
            "-" => {
                if path.replace(a).is_some() {
                    return Err("multiple traces".into());
                }
            }
            _ if a.starts_with('-') => return Err(format!("unknown flag {a}")),
            _ => {
                if path.replace(a).is_some() {
                    return Err("multiple traces".into());
                }
            }
        }
    }
    let path = path.ok_or(HELP)?;
    let data = if path == "-" {
        let mut s = String::new();
        io::stdin()
            .read_to_string(&mut s)
            .map_err(|e| e.to_string())?;
        s
    } else {
        fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"))?
    };
    let jobs = parse(&data)?;
    let first = jobs[0].arrival;
    let end = jobs.iter().fold(0u64, |t, j| t.max(j.arrival) + j.service);
    let window = window.unwrap_or(first + (end - first).div_ceil(2));
    if window <= first || window > end {
        return Err(format!("window must be in {}..={end}", first + 1));
    }
    if jobs
        .iter()
        .map(|j| j.service.div_ceil(quantum))
        .sum::<u64>()
        > 10_000_000
    {
        return Err("over ten million fair-share slices, increase --quantum".into());
    }
    let fifo = simulate(&jobs, None, window);
    let fair = simulate(&jobs, Some(quantum), window);
    assert_eq!((fifo.end, fair.end), (end, end));
    assert_eq!(
        fifo.shares.values().sum::<u64>(),
        fair.shares.values().sum::<u64>()
    );
    let a = fifo.render("fifo", json);
    let b = fair.render("fair", json);
    Ok(if json {
        format!("{{\"version\":1,\"quantum\":{quantum},\"reports\":[{a},{b}]}}\n")
    } else {
        format!("{} jobs | fair quantum {quantum} | times in ticks\nPolicy       Busy    End     Util    P50    P95    P99    Max  Max resp     Jain\n{a}{b}",jobs.len())
    })
}
fn main() {
    match run() {
        Ok(out) => {
            if let Err(e) = io::stdout().write_all(out.as_bytes()) {
                if e.kind() != io::ErrorKind::BrokenPipe {
                    eprintln!("{e}");
                    std::process::exit(1)
                }
            }
        }
        Err(e) => {
            eprintln!("queueforge: {e}");
            std::process::exit(2)
        }
    }
}
