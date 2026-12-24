/// One page of a listing: the items that sort after a cursor, up to a limit. The default page
/// starts at the beginning with the listing's own limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<C> {
    after: Option<C>,
    limit: Option<u32>,
}

impl<C> Default for Page<C> {
    fn default() -> Self {
        Self {
            after: None,
            limit: None,
        }
    }
}

impl<C> Page<C> {
    /// Starts after `cursor`, usually the last item of the previous page.
    #[must_use]
    pub fn after(mut self, cursor: C) -> Self {
        self.after = Some(cursor);
        self
    }

    /// Returns at most `limit` items.
    #[must_use]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub(crate) fn cursor(&self) -> Option<&C> {
        self.after.as_ref()
    }

    pub(crate) fn size(&self) -> Option<u32> {
        self.limit
    }

    pub(crate) fn size_or(&self, default: u32) -> u32 {
        self.limit.unwrap_or(default)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_page_starts_at_the_beginning_with_the_listing_limit() {
        let page = Page::<String>::default();
        assert_eq!(page.cursor(), None);
        assert_eq!(page.size(), None);
        assert_eq!(page.size_or(1000), 1000);
    }

    #[test]
    fn a_page_keeps_its_cursor_and_limit() {
        let page = Page::default().after("b".to_string()).limit(10);
        assert_eq!(
            page.cursor().map(String::as_str),
            Some("b")
        );
        assert_eq!(page.size_or(1000), 10);
    }
}
