use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use futures::task::AtomicWaker;

/// How many items a stream's caller says it will take before it has taken
/// any (the open carries one of them).
pub const WINDOW: u32 = 4096;
/// How many items it takes before saying so again.
pub const TOP_UP: u32 = 2048;

/// How many items a stream may still write, and who waits to write one.
/// Atomic, so an item takes its credit with no lock.
pub(crate) struct Credit {
    left: AtomicU32,
    wake: AtomicWaker,
}

impl Credit {
    pub(crate) fn new(left: u32) -> Self {
        Self { left: AtomicU32::new(left), wake: AtomicWaker::new() }
    }

    pub(crate) fn grant(&self, n: u32) {
        let _ = self.left.fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| Some(left.saturating_add(n)));
        self.wake.wake();
    }

    /// Up to `most` of the credit there is, or `Pending` with the waker kept
    /// if there is none.
    pub(crate) fn poll_take(&self, cx: &mut Context<'_>, most: u32) -> Poll<u32> {
        let take = || self.left.fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| (left > 0).then(|| left - left.min(most)));
        if let Ok(left) = take() {
            return Poll::Ready(left.min(most));
        }
        self.wake.register(cx.waker());
        // Granted between the first look and the waker kept.
        match take() {
            Ok(left) => Poll::Ready(left.min(most)),
            Err(_) => Poll::Pending,
        }
    }
}
