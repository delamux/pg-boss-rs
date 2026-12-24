use super::Timestamp;
use crate::Error;

/// Times under this land in the first histogram slot; each later slot is √2 wider than the last.
pub(crate) const LATENCY_MIN_SECONDS: f64 = 0.01;
/// Slots of a wait or run histogram: one under the minimum, the log bins, and one open-ended.
pub(crate) const LATENCY_SLOTS: usize = 48;
/// Shortest time a histogram distinguishes; shorter ones count as this.
pub(crate) const LATENCY_FLOOR_SECONDS: f64 = 0.001;

const DEFAULT_LIMIT: u32 = 1000;
const MAX_LIMIT: u32 = 100_000;

/// One reading of a queue's counts, either the live cache or a recorded snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueStats {
    /// Queue name.
    pub name: String,
    /// Waiting jobs whose start time is still ahead.
    pub deferred_count: i32,
    /// Jobs not yet started, deferred or ready.
    pub queued_count: i32,
    /// Jobs a worker could fetch now.
    pub ready_count: i32,
    /// Jobs a worker holds.
    pub active_count: i32,
    /// Jobs that failed for good and are still stored.
    pub failed_count: i32,
    /// Every job the queue has stored.
    pub total_count: i32,
    /// Jobs created in the interval the snapshot counted; `None` outside recorded history.
    pub created_delta: Option<i32>,
    /// Jobs completed in that interval.
    pub completed_delta: Option<i32>,
    /// Jobs failed in that interval.
    pub failed_delta: Option<i32>,
    /// Length of that interval in seconds.
    pub delta_seconds: Option<i32>,
    /// End of that interval.
    pub delta_on: Option<Timestamp>,
    /// Histogram of how long the finished jobs waited before starting.
    pub wait_bins: Option<Vec<i64>>,
    /// Histogram of how long the finished jobs ran.
    pub run_bins: Option<Vec<i64>>,
    /// Age of the oldest ready job, in seconds.
    pub ready_oldest_seconds: Option<i32>,
    /// When the reading was taken.
    pub captured_on: Timestamp,
    /// The percentiles asked for, read from this reading's histograms.
    pub percentiles: Option<Vec<LatencyPercentile>>,
}

/// A percentile of the wait and run times of one reading.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LatencyPercentile {
    /// The percent, from 1 to 100, such as 95 or 99.9.
    pub p: f64,
    /// Seconds below which `p` percent of the jobs waited; `None` without a histogram.
    pub wait_seconds: Option<f64>,
    /// Seconds below which `p` percent of the jobs ran.
    pub run_seconds: Option<f64>,
}

/// How a bucketed history collapses the readings in one bucket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StatsAggregate {
    /// The highest count.
    #[default]
    Max,
    /// The lowest count.
    Min,
    /// The rounded mean.
    Avg,
}

impl StatsAggregate {
    pub(crate) fn sql(self, column: &str) -> String {
        match self {
            StatsAggregate::Max => format!("max({column})::int"),
            StatsAggregate::Min => format!("min({column})::int"),
            StatsAggregate::Avg => format!("round(avg({column}))::int"),
        }
    }
}

/// How recorded history is grouped into time buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StatsBucket {
    /// Buckets this many seconds wide.
    Seconds(u32),
    /// As wide as needed for the range to fit in about this many buckets.
    MaxDataPoints(u32),
}

impl StatsBucket {
    pub(crate) fn width(self) -> u32 {
        match self {
            StatsBucket::Seconds(width) | StatsBucket::MaxDataPoints(width) => width,
        }
    }
}

/// What [`crate::PgBoss::get_queue_stats`] reads.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueStatsOptions {
    pub(crate) from: Option<Timestamp>,
    pub(crate) to: Option<Timestamp>,
    pub(crate) limit: u32,
    pub(crate) bucket: Option<StatsBucket>,
    pub(crate) aggregate: StatsAggregate,
    pub(crate) force: bool,
    pub(crate) percentiles: Option<Vec<f64>>,
}

impl Default for QueueStatsOptions {
    fn default() -> Self {
        Self {
            from: None,
            to: None,
            limit: DEFAULT_LIMIT,
            bucket: None,
            aggregate: StatsAggregate::default(),
            force: false,
            percentiles: None,
        }
    }
}

impl QueueStatsOptions {
    /// Starts building options.
    pub fn builder() -> QueueStatsOptionsBuilder {
        QueueStatsOptionsBuilder::default()
    }
}

/// Builder for [`QueueStatsOptions`].
#[derive(Debug, Clone, Default)]
pub struct QueueStatsOptionsBuilder {
    options: QueueStatsOptions,
}

impl QueueStatsOptionsBuilder {
    /// Recorded history from this time on.
    pub fn from(mut self, instant: Timestamp) -> Self {
        self.options.from = Some(instant);
        self
    }

    /// Recorded history up to this time.
    pub fn to(mut self, instant: Timestamp) -> Self {
        self.options.to = Some(instant);
        self
    }

    /// Most readings to return, newest first, from 1 to 100000. Defaults to 1000.
    pub fn limit(mut self, limit: u32) -> Self {
        self.options.limit = limit;
        self
    }

    /// Groups recorded history into time buckets.
    pub fn bucket(mut self, bucket: StatsBucket) -> Self {
        self.options.bucket = Some(bucket);
        self
    }

    /// How each bucket collapses its counts. Defaults to the maximum.
    pub fn aggregate(mut self, aggregate: StatsAggregate) -> Self {
        self.options.aggregate = aggregate;
        self
    }

    /// Recounts the live cache unless it is under a minute old.
    pub fn force(mut self, force: bool) -> Self {
        self.options.force = force;
        self
    }

    /// Percentiles to read from each reading's histograms, each from 1 to 100, such as 50, 95
    /// or 99.9.
    pub fn percentiles<P: Into<f64>>(mut self, percentiles: impl IntoIterator<Item = P>) -> Self {
        self.options.percentiles = Some(percentiles.into_iter().map(Into::into).collect());
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<QueueStatsOptions, Error> {
        let options = self.options;
        if !(1..=MAX_LIMIT).contains(&options.limit) {
            return Err(Error::InvalidOption {
                option: "limit",
                rule: "must be between 1 and 100000",
            });
        }
        if options.bucket.is_some_and(|bucket| bucket.width() == 0) {
            return Err(Error::InvalidOption {
                option: "bucket",
                rule: "must be a positive width",
            });
        }
        let percentiles = options
            .percentiles
            .map(|percents| {
                let valid = !percents.is_empty() && percents.iter().all(|p| PERCENTS.contains(p));
                valid
                    .then(|| unique_in_order(percents))
                    .ok_or(Error::InvalidOption {
                        option: "percentiles",
                        rule: "must be a non-empty list of percents from 1 to 100",
                    })
            })
            .transpose()?;
        Ok(QueueStatsOptions {
            percentiles,
            ..options
        })
    }
}

/// The percents a percentile may ask for.
const PERCENTS: std::ops::RangeInclusive<f64> = 1.0..=100.0;

fn unique_in_order(values: Vec<f64>) -> Vec<f64> {
    values.into_iter().fold(Vec::new(), |mut kept, value| {
        if !kept.contains(&value) {
            kept.push(value);
        }
        kept
    })
}

/// Adds two histograms slot by slot, as if their jobs were recorded together. `None` counts as
/// empty, and the result is `None` only when both are.
pub fn add_bins(a: Option<&[i64]>, b: Option<&[i64]>) -> Option<Vec<i64>> {
    match (a, b) {
        (None, None) => None,
        (Some(only), None) | (None, Some(only)) => Some(only.to_vec()),
        (Some(a), Some(b)) => Some(
            a.iter()
                .enumerate()
                .map(|(slot, count)| count + b.get(slot).copied().unwrap_or_default())
                .collect(),
        ),
    }
}

/// Seconds below which `p` percent of a histogram's jobs fall, estimated within the slot that
/// holds the target job. `None` for an empty histogram or a percent outside 1 to 100.
pub fn percentile(bins: &[i64], p: f64) -> Option<f64> {
    let total: i64 = bins.iter().sum();
    if total <= 0 || !PERCENTS.contains(&p) || bins.is_empty() {
        return None;
    }
    let target = p / 100.0 * total as f64;
    let last = bins.len() - 1;
    let (slot, seen) = slot_holding(bins, target);
    if slot == 0 {
        return Some(LATENCY_MIN_SECONDS);
    }
    let lower = LATENCY_MIN_SECONDS * std::f64::consts::SQRT_2.powf((slot - 1) as f64);
    if slot == last {
        return Some(lower);
    }
    Some(lower * std::f64::consts::SQRT_2.powf((target - seen) / bins[slot] as f64))
}

// The slot holding the `target`-th job, with how many jobs the slots before it hold. The last
// slot is open-ended, so it holds every target the others fall short of.
fn slot_holding(bins: &[i64], target: f64) -> (usize, f64) {
    let last = bins.len().saturating_sub(1);
    bins.iter()
        .map(|count| *count as f64)
        .enumerate()
        .scan(0.0, |seen, (slot, count)| {
            let before = *seen;
            *seen += count;
            Some((slot, before, count))
        })
        .find(|(slot, before, count)| *slot == last || (*count > 0.0 && before + count >= target))
        .map_or((last, 0.0), |(slot, before, _)| {
            (slot, before)
        })
}

/// The percentiles asked for, read from a reading's histograms.
pub(crate) fn read_percentiles(
    percents: &[f64],
    wait_bins: Option<&[i64]>,
    run_bins: Option<&[i64]>,
) -> Vec<LatencyPercentile> {
    percents
        .iter()
        .map(|&p| LatencyPercentile {
            p,
            wait_seconds: wait_bins.and_then(|bins| percentile(bins, p)),
            run_seconds: run_bins.and_then(|bins| percentile(bins, p)),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bins(filled: &[(usize, i64)]) -> Vec<i64> {
        let mut bins = vec![0; LATENCY_SLOTS];
        filled.iter().for_each(|(slot, count)| bins[*slot] = *count);
        bins
    }

    #[test]
    fn percentile_of_an_empty_histogram_is_unknown() {
        assert_eq!(percentile(&bins(&[]), 50.0), None);
    }

    #[test]
    fn percentile_in_the_first_slot_is_the_minimum() {
        assert_eq!(
            percentile(&bins(&[(0, 4)]), 95.0),
            Some(LATENCY_MIN_SECONDS)
        );
    }

    #[test]
    fn percentile_interpolates_within_its_slot() {
        let histogram = bins(&[(3, 10)]);
        let lower = LATENCY_MIN_SECONDS * 2.0;
        let p50 = percentile(&histogram, 50.0).unwrap();
        assert!((p50 - lower * std::f64::consts::SQRT_2.powf(0.5)).abs() < 1e-12);
        let p100 = percentile(&histogram, 100.0).unwrap();
        assert!((p100 - lower * std::f64::consts::SQRT_2).abs() < 1e-12);
    }

    #[test]
    fn percentile_in_the_last_slot_is_its_lower_edge() {
        let last = LATENCY_SLOTS - 1;
        let edge = LATENCY_MIN_SECONDS * std::f64::consts::SQRT_2.powf((last - 1) as f64);
        assert_eq!(
            percentile(&bins(&[(last, 1)]), 99.0),
            Some(edge)
        );
    }

    #[test]
    fn adding_bins_treats_none_as_empty() {
        assert_eq!(add_bins(None, None), None);
        assert_eq!(
            add_bins(Some(&[1, 2]), None),
            Some(vec![1, 2])
        );
        assert_eq!(
            add_bins(Some(&[1, 2]), Some(&[3, 4])),
            Some(vec![4, 6])
        );
    }

    #[test]
    fn options_dedupe_percentiles_and_check_ranges() {
        let options = QueueStatsOptions::builder()
            .percentiles([95, 50, 95])
            .build()
            .unwrap();
        assert_eq!(
            options.percentiles,
            Some(vec![95.0, 50.0])
        );
        let fractional = QueueStatsOptions::builder()
            .percentiles([99.9, 50.0])
            .build()
            .unwrap();
        assert_eq!(
            fractional.percentiles,
            Some(vec![99.9, 50.0])
        );
        assert!(
            QueueStatsOptions::builder()
                .percentiles([0])
                .build()
                .is_err()
        );
        assert!(
            QueueStatsOptions::builder()
                .percentiles(Vec::<f64>::new())
                .build()
                .is_err()
        );
        assert!(QueueStatsOptions::builder().limit(0).build().is_err());
        assert!(
            QueueStatsOptions::builder()
                .bucket(StatsBucket::Seconds(0))
                .build()
                .is_err()
        );
    }
}
