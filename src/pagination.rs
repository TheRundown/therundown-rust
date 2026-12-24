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
/// stops when a page has no next cursor, or repeats a cursor it already used. An empty page with
/// a new cursor does not end it: the walk goes on to the next page. The first error ends the
/// walk.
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
                    if next.is_empty() || !self.seen.insert(next.clone()) {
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
