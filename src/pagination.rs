//! Walking a cursor-paged endpoint item by item.

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;

use crate::error::Result;

type PageFuture<T> = Pin<Box<dyn Future<Output = Result<(Vec<T>, String)>> + Send>>;

/// Every item of a cursor-paged endpoint, page by page. The `items` method of a paged request
/// returns one.
///
/// Each page is one request, made when the previous page has been read to its end. The walk
/// stops when a page has no next cursor, has no items, or repeats a cursor it already used. The
/// first error ends the walk.
///
/// Read it with [`next`](Paginator::next):
///
/// ```no_run
/// # async fn run(client: therundown::Client) -> therundown::Result<()> {
/// let mut futures = client.futures().list(2).limit(100).items();
/// while let Some(item) = futures.next().await {
///     let item = item?;
///     println!("{:?}", item.event_id);
/// }
/// # Ok(())
/// # }
/// ```
///
/// It is also a [`Stream`], for the adapters of the `futures` crate.
pub struct Paginator<T> {
    fetch: Box<dyn FnMut(String) -> PageFuture<T> + Send>,
    pending: Option<PageFuture<T>>,
    buffer: VecDeque<T>,
    cursor: String,
    seen: HashSet<String>,
    done: bool,
}

impl<T> Paginator<T> {
    /// `fetch` gets a cursor (empty for the first page) and returns the items of that page and
    /// the cursor of the next one (empty when there is none).
    pub(crate) fn new<F, Fut>(start: String, mut fetch: F) -> Self
    where
        F: FnMut(String) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(Vec<T>, String)>> + Send + 'static,
    {
        let mut seen = HashSet::new();
        if !start.is_empty() {
            seen.insert(start.clone());
        }
        Paginator {
            fetch: Box::new(move |cursor| Box::pin(fetch(cursor))),
            pending: None,
            buffer: VecDeque::new(),
            cursor: start,
            seen,
            done: false,
        }
    }

    /// The next item, or `None` when the walk is over. An error is returned once and ends the
    /// walk.
    pub async fn next(&mut self) -> Option<Result<T>> {
        std::future::poll_fn(|cx| self.poll_item(cx)).await
    }

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        loop {
            if let Some(item) = self.buffer.pop_front() {
                return Poll::Ready(Some(Ok(item)));
            }
            if self.done {
                return Poll::Ready(None);
            }
            let cursor = self.cursor.clone();
            let page = self.pending.get_or_insert_with(|| (self.fetch)(cursor));
            let result = match page.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result,
            };
            self.pending = None;
            match result {
                Err(err) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(err)));
                }
                Ok((items, next)) => {
                    if next.is_empty() || items.is_empty() || !self.seen.insert(next.clone()) {
                        self.done = true;
                    }
                    self.cursor = next;
                    self.buffer.extend(items);
                }
            }
        }
    }
}

// Nothing in a Paginator is pinned in place: the page future is boxed.
impl<T> Unpin for Paginator<T> {}

impl<T> Stream for Paginator<T> {
    type Item = Result<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_item(cx)
    }
}

impl<T> fmt::Debug for Paginator<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Paginator")
            .field("buffered", &self.buffer.len())
            .field("cursor", &self.cursor)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::error::Error;

    /// A paginator over fixed pages, keyed by cursor. It records the cursors it was asked for.
    fn over(
        start: &str,
        pages: Vec<(&'static str, Vec<i64>, &'static str)>,
    ) -> (Paginator<i64>, Arc<Mutex<Vec<String>>>) {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        let paginator = Paginator::new(start.to_string(), move |cursor: String| {
            log.lock().unwrap().push(cursor.clone());
            let page = pages
                .iter()
                .find(|(key, _, _)| *key == cursor)
                .map(|(_, items, next)| (items.clone(), next.to_string()));
            async move { page.ok_or_else(|| Error::invalid(format!("no page for cursor {cursor:?}"))) }
        });
        (paginator, asked)
    }

    async fn collect(mut p: Paginator<i64>) -> (Vec<i64>, Option<String>) {
        let mut items = Vec::new();
        while let Some(item) = p.next().await {
            match item {
                Ok(item) => items.push(item),
                Err(err) => return (items, Some(err.to_string())),
            }
        }
        (items, None)
    }

    #[tokio::test]
    async fn walks_every_page_and_stops_without_a_cursor() {
        let (p, asked) = over(
            "",
            vec![("", vec![1, 2], "a"), ("a", vec![3], "b"), ("b", vec![4, 5], "")],
        );
        assert_eq!(collect(p).await, (vec![1, 2, 3, 4, 5], None));
        assert_eq!(*asked.lock().unwrap(), ["", "a", "b"]);
    }

    #[tokio::test]
    async fn starts_at_the_given_cursor() {
        let (p, asked) = over("a", vec![("", vec![1, 2], "a"), ("a", vec![3], "")]);
        assert_eq!(collect(p).await, (vec![3], None));
        assert_eq!(*asked.lock().unwrap(), ["a"]);
    }

    #[tokio::test]
    async fn stops_on_an_empty_page() {
        let (p, asked) = over(
            "",
            vec![("", vec![1], "a"), ("a", vec![], "b"), ("b", vec![9], "")],
        );
        assert_eq!(collect(p).await, (vec![1], None));
        assert_eq!(*asked.lock().unwrap(), ["", "a"]);
    }

    #[tokio::test]
    async fn stops_when_a_cursor_repeats() {
        let (p, asked) = over("", vec![("", vec![1], "a"), ("a", vec![2], "a")]);
        assert_eq!(collect(p).await, (vec![1, 2], None));
        assert_eq!(*asked.lock().unwrap(), ["", "a"]);

        // The start cursor counts as used.
        let (p, asked) = over("a", vec![("a", vec![2], "b"), ("b", vec![3], "a")]);
        assert_eq!(collect(p).await, (vec![2, 3], None));
        assert_eq!(*asked.lock().unwrap(), ["a", "b"]);

        // So does every cursor used since, not only the last one.
        let (p, asked) = over(
            "",
            vec![("", vec![1], "a"), ("a", vec![2], "b"), ("b", vec![3], "a")],
        );
        assert_eq!(collect(p).await, (vec![1, 2, 3], None));
        assert_eq!(*asked.lock().unwrap(), ["", "a", "b"]);
    }

    #[tokio::test]
    async fn an_error_is_returned_once_and_ends_the_walk() {
        let (mut p, asked) = over("", vec![("", vec![1], "missing")]);
        assert_eq!(p.next().await.unwrap().unwrap(), 1);
        assert!(p.next().await.unwrap().is_err());
        assert!(p.next().await.is_none());
        assert!(p.next().await.is_none());
        assert_eq!(*asked.lock().unwrap(), ["", "missing"]);
    }

    #[tokio::test]
    async fn no_request_is_made_until_the_first_item_is_asked_for() {
        let (mut p, asked) = over("", vec![("", vec![1], "a"), ("a", vec![2], "")]);
        assert!(asked.lock().unwrap().is_empty());
        assert_eq!(p.next().await.unwrap().unwrap(), 1);
        // The second page is asked for when the first has been read to its end.
        assert_eq!(*asked.lock().unwrap(), [""]);
        assert_eq!(p.next().await.unwrap().unwrap(), 2);
        assert_eq!(asked.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn works_as_a_stream() {
        use futures_util::StreamExt;
        let (p, _) = over("", vec![("", vec![1, 2], "a"), ("a", vec![3], "")]);
        let items: Vec<i64> = p.map(|item| item.unwrap()).collect().await;
        assert_eq!(items, vec![1, 2, 3]);
    }
}
