use crate::Error;

/// Default page floor: below 1 MB the waste is irrelevant and the statistics are noisy.
const DEFAULT_MIN_PAGES: u32 = 128;
/// Default density ceiling: a healthy job index packs 140-170 entries per page.
const DEFAULT_MAX_ENTRIES_PER_PAGE: f64 = 5.0;
/// Default size ratio against the pages the live entries need.
const DEFAULT_MIN_SIZE_RATIO: f64 = 4.0;
/// Default rebuild cap: 2 GB.
const DEFAULT_MAX_INDEX_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// When a job index counts as bloated, and which ones a reindex pass may rebuild.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReindexOptions {
    pub(crate) min_pages: u32,
    pub(crate) max_entries_per_page: f64,
    pub(crate) min_size_ratio: f64,
    pub(crate) max_index_bytes: u64,
    pub(crate) force: bool,
}

impl Default for ReindexOptions {
    fn default() -> Self {
        Self {
            min_pages: DEFAULT_MIN_PAGES,
            max_entries_per_page: DEFAULT_MAX_ENTRIES_PER_PAGE,
            min_size_ratio: DEFAULT_MIN_SIZE_RATIO,
            max_index_bytes: DEFAULT_MAX_INDEX_BYTES,
            force: false,
        }
    }
}

impl ReindexOptions {
    /// Starts building options.
    pub fn builder() -> ReindexOptionsBuilder {
        ReindexOptionsBuilder::default()
    }

    /// Whether every job index is targeted, ignoring the bloat check and the interval.
    pub fn force(&self) -> bool {
        self.force
    }
}

/// Builder for [`ReindexOptions`].
#[derive(Debug, Clone, Default)]
pub struct ReindexOptionsBuilder {
    options: ReindexOptions,
}

impl ReindexOptionsBuilder {
    /// Ignores indexes of at most this many 8 kB pages. Defaults to 128.
    pub fn min_pages(mut self, pages: u32) -> Self {
        self.options.min_pages = pages;
        self
    }

    /// Live entries per page below which an index is bloated. Defaults to 5.
    pub fn max_entries_per_page(mut self, entries: f64) -> Self {
        self.options.max_entries_per_page = entries;
        self
    }

    /// How many times larger than its live entries need an index must be to count as bloated.
    /// Defaults to 4.
    pub fn min_size_ratio(mut self, ratio: f64) -> Self {
        self.options.min_size_ratio = ratio;
        self
    }

    /// Never rebuilds an index larger than this many bytes. Defaults to 2 GB.
    pub fn max_index_bytes(mut self, bytes: u64) -> Self {
        self.options.max_index_bytes = bytes;
        self
    }

    /// Targets every job index and skips the interval claim. Only for explicit calls.
    pub fn force(mut self, force: bool) -> Self {
        self.options.force = force;
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<ReindexOptions, Error> {
        let options = self.options;
        let rules = [
            (
                options.max_entries_per_page.is_finite() && options.max_entries_per_page > 0.0,
                "max_entries_per_page",
                "must be a finite number > 0",
            ),
            (
                options.min_size_ratio.is_finite() && options.min_size_ratio >= 0.0,
                "min_size_ratio",
                "must be a finite number >= 0",
            ),
            (
                options.max_index_bytes > 0,
                "max_index_bytes",
                "must be > 0",
            ),
        ];
        rules
            .into_iter()
            .find(|(valid, _, _)| !valid)
            .map_or(Ok(options), |(_, option, rule)| {
                Err(Error::InvalidOption { option, rule })
            })
    }
}

/// A job index the density check found bloated, or a forced target.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexBloat {
    /// Index name, unqualified.
    pub name: String,
    /// The job table it belongs to.
    pub table: String,
    /// Size in 8 kB pages.
    pub pages: i32,
    /// Live entries, as of the last VACUUM or ANALYZE.
    pub entries: f64,
    /// Size on disk.
    pub bytes: i64,
    /// Whether the connected role can rebuild it.
    pub owned: bool,
}

impl IndexBloat {
    /// Whether a pass may rebuild it under the options' size cap.
    pub(crate) fn rebuildable(&self, options: &ReindexOptions) -> bool {
        self.owned && u64::try_from(self.bytes).is_ok_and(|bytes| bytes <= options.max_index_bytes)
    }
}

/// What a reindex pass did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReindexReport {
    /// Indexes the density check found bloated.
    pub bloated: Vec<IndexBloat>,
    /// Indexes rebuilt.
    pub rebuilt: Vec<String>,
    /// Indexes whose rebuild failed, with the error.
    pub failed: Vec<(String, String)>,
    /// Interrupted-rebuild leftovers dropped.
    pub dropped_leftovers: Vec<String>,
    /// Whether the pass ran; false when another instance holds the interval.
    pub ran: bool,
}

/// Whose stubs of interrupted rebuilds a reindex drops before rebuilding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StubOwner {
    /// Stubs owned by any role, for an operator allowed to drop them all.
    AnyRole,
    /// Only stubs the connected role owns or is a member of.
    CurrentRole,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_upstream() {
        let options = ReindexOptions::builder().build().unwrap();
        assert_eq!(options.min_pages, 128);
        assert_eq!(options.max_entries_per_page, 5.0);
        assert_eq!(options.min_size_ratio, 4.0);
        assert_eq!(options.max_index_bytes, 2_147_483_648);
        assert!(!options.force());
    }

    #[test]
    fn rejects_thresholds_upstream_rejects() {
        let invalid = |builder: ReindexOptionsBuilder| builder.build().is_err();
        assert!(invalid(
            ReindexOptions::builder().max_entries_per_page(0.0)
        ));
        assert!(invalid(
            ReindexOptions::builder().max_entries_per_page(f64::NAN)
        ));
        assert!(invalid(
            ReindexOptions::builder().min_size_ratio(-1.0)
        ));
        assert!(invalid(
            ReindexOptions::builder().max_index_bytes(0)
        ));
    }

    #[test]
    fn only_owned_indexes_under_the_cap_are_rebuildable() {
        let options = ReindexOptions::builder()
            .max_index_bytes(100)
            .build()
            .unwrap();
        let index = |bytes, owned| IndexBloat {
            name: "i".into(),
            table: "t".into(),
            pages: 1,
            entries: 0.0,
            bytes,
            owned,
        };
        assert!(index(100, true).rebuildable(&options));
        assert!(!index(101, true).rebuildable(&options));
        assert!(!index(1, false).rebuildable(&options));
    }
}
