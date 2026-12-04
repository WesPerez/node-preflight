//! One collector, with application-owned node discovery, transport and leases.
//!
//! The adapter must enforce `Batch::deadline` on all work, including cleanup.
//! `Batch::probe_deadline` reserves cleanup time. The collector does not drop
//! an adapter future on timeout: doing so could abandon a remote lease. A caller
//! cancelling the collector must use its application's durable cleanup journal.
use std::{future::Future, time::Duration};
use tokio::time::Instant;

#[derive(Clone, Debug)]
pub struct Options {
    pub batch_size: usize,
    pub pool_size: usize,
    /// Includes the first batch. Each candidate is scheduled at most once.
    pub max_batches: usize,
    pub batch_timeout: Duration,
    /// Ordered exclusive group ends. A batch never crosses one of these
    /// boundaries, so a later source cannot start before the prior one ends.
    pub batch_boundaries: Vec<usize>,
    /// Optional absolute deadline for all work in this call, including cleanup.
    pub deadline: Option<Instant>,
}
impl Default for Options {
    fn default() -> Self {
        Self { batch_size: 64, pool_size: 10, max_batches: 10,
            batch_timeout: Duration::from_secs(10), batch_boundaries: Vec::new(), deadline: None }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Batch {
    pub number: usize,
    pub deadline: Instant,
}

impl Batch {
    /// Reserve up to the final second (10% of the remaining batch) for cleanup.
    /// Unresolved cleanup belongs to the application's durable reconciler,
    /// never an additional per-batch network budget.
    pub fn probe_deadline(self) -> Instant {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        self.deadline - (remaining / 10).min(Duration::from_secs(1))
    }
}

#[derive(Clone, Debug)]
pub struct Observation<T> {
    pub value: T,
    /// Total measured anonymous target latency; excludes lease cleanup.
    pub latency: Duration,
    /// True only if EVERY URL passed, route was confirmed, and cleanup finished.
    pub usable: bool,
    /// Application decision: stop collection and publish no candidate pool.
    /// Raw challenge / Retry-After evidence remains in `value`.
    pub stop: bool,
}

#[derive(Debug)]
pub struct Report<T> {
    pub pool: Vec<T>,
    /// All evidence in input order, including failures and cleanup uncertainty.
    pub observations: Vec<Observation<T>>,
    pub batches: usize,
    pub stopped: bool,
    pub deadline_reached: bool,
}

#[derive(Debug)]
pub enum Error<E> { InvalidOptions, IncompleteBatch, Adapter(E) }
impl<E: std::fmt::Display> std::fmt::Display for Error<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidOptions => f.write_str("invalid node preflight options or URLs"),
            Self::IncompleteBatch => f.write_str("preflight adapter omitted node outcomes"),
            Self::Adapter(e) => write!(f, "preflight adapter: {e}"),
        }
    }
}
impl<E: std::error::Error + 'static> std::error::Error for Error<E> {}

/// Collect a usable pool from the full candidate list, in bounded batches.
///
/// `probe` receives owned batches and all required URLs. It returns exactly one
/// observation per input node, in the same order, after cleanup. URL policy and
/// response interpretation belong to the application. Finish the current batch,
/// stop once the pool reaches its target, then stable-sort by measured latency.
/// Exhaustion / deadline returns a smaller pool (possibly empty), never retries
/// a failed node, and never performs application business operations.
pub async fn collect<N: Clone, T: Clone, E, F, Fut>(
    nodes: &[N], urls: &[String], options: Options, mut probe: F,
) -> Result<Report<T>, Error<E>>
where F: FnMut(Vec<N>, Vec<String>, Batch) -> Fut,
      Fut: Future<Output = Result<Vec<Observation<T>>, E>>,
{
    if options.batch_size == 0 || options.pool_size == 0 || options.max_batches == 0
        || options.batch_timeout.is_zero() || urls.is_empty() || urls.iter().any(|s| s.trim().is_empty())
        || options.batch_boundaries.iter().any(|end|*end==0||*end>nodes.len())
        || options.batch_boundaries.windows(2).any(|pair|pair[0]>=pair[1]) {
        return Err(Error::InvalidOptions);
    }
    let mut report = Report { pool: Vec::new(), observations: Vec::new(), batches: 0,
        stopped: false, deadline_reached: false };
    let mut usable = 0;
    let mut offset=0;
    while offset<nodes.len()&&report.batches<options.max_batches {
        let group_end=options.batch_boundaries.iter().copied().find(|end|*end>offset).unwrap_or(nodes.len());
        let end=offset.saturating_add(options.batch_size).min(group_end);
        let batch_nodes=&nodes[offset..end];
        let now = Instant::now();
        if options.deadline.is_some_and(|d| now >= d) { report.deadline_reached = true; break; }
        let deadline = options.deadline.map_or(now + options.batch_timeout, |d| d.min(now + options.batch_timeout));
        let batch = Batch { number: report.batches + 1, deadline };
        let rows = probe(batch_nodes.to_vec(), urls.to_vec(), batch).await.map_err(Error::Adapter)?;
        if rows.len() != batch_nodes.len() { return Err(Error::IncompleteBatch); }
        offset=end;
        report.batches += 1;
        usable += rows.iter().filter(|r| r.usable).count();
        report.stopped |= rows.iter().any(|r| r.stop);
        report.observations.extend(rows);
        if report.stopped || usable >= options.pool_size { break; }
    }
    if !report.stopped {
        let mut qualified: Vec<_> = report.observations.iter().filter(|r| r.usable).collect();
        qualified.sort_by_key(|r| r.latency);
        report.pool = qualified.into_iter().take(options.pool_size).map(|r| r.value.clone()).collect();
    }
    report.deadline_reached |= options.deadline.is_some_and(|d| Instant::now() >= d);
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(n: usize, usable: bool) -> Observation<usize> {
        Observation { value: n, latency: Duration::from_millis((1000-n) as u64), usable, stop: false }
    }
    #[tokio::test]
    async fn accumulates_two_five_three_and_stops_before_fourth_batch() {
        let nodes: Vec<_> = (0..600).collect();
        let urls = vec!["https://one.example/".into(), "https://two.example/".into()];
        let report = collect(&nodes, &urls, Options::default(), |batch, targets, context| async move {
            assert_eq!(targets.len(), 2);
            let count = [2, 5, 3][context.number-1];
            Ok::<_, String>(batch.into_iter().enumerate().map(|(i,n)| row(n, i<count)).collect())
        }).await.unwrap();
        assert_eq!(report.batches, 3);
        assert_eq!(report.observations.len(), 192);
        assert_eq!(report.pool, vec![130,129,128,68,67,66,65,64,1,0]);
    }
    #[tokio::test]
    async fn partial_pool_retry_budget_and_stop_preserve_evidence() {
        let options = Options { batch_size: 2, max_batches: 2, ..Options::default() };
        let urls = vec!["https://example.org".into()];
        let report = collect(&(0..20).collect::<Vec<_>>(), &urls, options.clone(), |nodes,_,_| async move {
            Ok::<_, String>(nodes.into_iter().map(|n| row(n,n==1)).collect())
        }).await.unwrap();
        assert_eq!((report.batches, report.observations.len(), report.pool), (2,4,vec![1]));
        let report = collect(&[0,1,2], &urls, options, |nodes,_,_| async move {
            Ok::<_, String>(nodes.into_iter().map(|n| {let mut r=row(n,true);r.stop=n==1;r}).collect())
        }).await.unwrap();
        assert!(report.stopped && report.pool.is_empty());
        assert_eq!(report.observations.len(), 2);
    }
    #[tokio::test]
    async fn priority_source_partial_batch_finishes_before_fallback_starts() {
        let options=Options {batch_boundaries:vec![65],pool_size:2,..Options::default()};
        let report=collect(&(0..200).collect::<Vec<_>>(),&["https://example.org".into()],options,|nodes,_,context|async move {
            assert_eq!(nodes.len(),if context.number==1 {64}else{1});
            Ok::<_,String>(nodes.into_iter().map(|n|row(n,n==0||n==64)).collect())
        }).await.unwrap();
        assert_eq!((report.batches,report.observations.len(),report.pool),(2,65,vec![64,0]));
    }
    #[tokio::test(start_paused = true)]
    async fn deadline_reserves_cleanup_and_prevents_next_batch() {
        let options = Options { batch_size: 1, deadline: Some(Instant::now()+Duration::from_secs(10)), ..Options::default() };
        let report = collect(&[0,1], &["https://example.org".into()], options, |nodes,_,context| async move {
            let probe_deadline=context.probe_deadline();
            assert!(probe_deadline<context.deadline);
            tokio::time::sleep_until(probe_deadline).await;
            // The cleanup finishes within the same absolute batch deadline.
            tokio::time::sleep_until(context.deadline).await;
            Ok::<_, String>(vec![row(nodes[0],false)])
        }).await.unwrap();
        assert!(report.deadline_reached);
        assert_eq!((report.batches,report.observations.len()),(1,1));
    }
    #[tokio::test]
    async fn rejects_invalid_options_and_missing_evidence() {
        let result = collect(&[0], &["x".into()], Options::default(), |_,_,_| async {Ok::<_,String>(Vec::<Observation<usize>>::new())}).await;
        assert!(matches!(result,Err(Error::IncompleteBatch)));
        let result = collect(&[0], &[], Options::default(), |_,_,_| async {Ok::<_,String>(Vec::<Observation<usize>>::new())}).await;
        assert!(matches!(result,Err(Error::InvalidOptions)));
    }
}
