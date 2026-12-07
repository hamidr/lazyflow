use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lazyflow::prelude::*;

struct TrackingBudget {
    cap: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    charge_calls: AtomicUsize,
    release_calls: AtomicUsize,
}

impl TrackingBudget {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            charge_calls: AtomicUsize::new(0),
            release_calls: AtomicUsize::new(0),
        })
    }

    fn used(&self) -> usize {
        self.used.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

impl MemoryBudget for TrackingBudget {
    fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded> {
        self.charge_calls.fetch_add(1, Ordering::SeqCst);
        loop {
            let current = self.used.load(Ordering::SeqCst);
            let next = current.checked_add(bytes).ok_or(MemoryExceeded)?;
            if next > self.cap {
                return Err(MemoryExceeded);
            }
            if self
                .used
                .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.peak.fetch_max(next, Ordering::SeqCst);
                return Ok(());
            }
        }
    }

    fn release(&self, bytes: usize) {
        self.release_calls.fetch_add(1, Ordering::SeqCst);
        let prev = self.used.fetch_sub(bytes, Ordering::SeqCst);
        assert!(
            prev >= bytes,
            "budget underflow: released {bytes} with {prev} used"
        );
    }
}

fn budget_ctx(cap: usize) -> (Arc<TrackingBudget>, Arc<MemoryContext>) {
    let budget = TrackingBudget::new(cap);
    let ctx = Arc::new(MemoryContext::new(
        Arc::clone(&budget) as Arc<dyn MemoryBudget>
    ));
    (budget, ctx)
}

fn string_budget_ctx(cap: usize) -> (Arc<TrackingBudget>, Arc<MemoryContext>) {
    let budget = TrackingBudget::new(cap);
    let ctx = Arc::new(
        MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
            .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity()),
    );
    (budget, ctx)
}

struct ChunkedSource<T> {
    chunks: VecDeque<Result<Vec<T>, PipeError>>,
}

impl<T: Send + 'static> ChunkedSource<T> {
    fn pipe(chunks: Vec<Result<Vec<T>, PipeError>>) -> Pipe<T> {
        let slot = Arc::new(Mutex::new(Some(VecDeque::from(chunks))));
        Pipe::from_pull(move || {
            let chunks = slot
                .lock()
                .unwrap()
                .take()
                .expect("ChunkedSource materialized more than once");
            Box::new(Self { chunks })
        })
    }
}

impl<T: Send + 'static> PullOperator<T> for ChunkedSource<T> {
    fn next_chunk(&mut self) -> ChunkFut<'_, T> {
        let next = self.chunks.pop_front();
        Box::pin(async move {
            match next {
                Some(Ok(chunk)) => Ok(Some(chunk)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        })
    }
}

fn sized_string(len: usize) -> String {
    let mut s = String::with_capacity(len);
    for _ in 0..len {
        s.push('a');
    }
    s
}

// =========================================================================
// chunks
// =========================================================================

#[tokio::test]
async fn chunks_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4])])
        .chunks(4)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn chunks_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 10);

    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4, 5])])
        .chunks(3)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![vec![1, 2, 3], vec![4, 5]]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn chunks_early_take_and_upstream_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 10);
    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4, 5])])
        .chunks(2)
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![vec![1, 2]]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 10);
    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Err(PipeError::from("boom"))])
        .chunks(4)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn chunks_uses_custom_sizer() {
    let s_cap = 128;
    let one_str = std::mem::size_of::<String>() + s_cap;
    let (budget, ctx) = string_budget_ctx(one_str + 16);

    let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])])
        .chunks(2)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert!(budget.peak() >= one_str);
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// sliding_window
// =========================================================================

#[tokio::test]
async fn sliding_window_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 2);

    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4])])
        .sliding_window(3)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn sliding_window_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 10);

    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4, 5])])
        .sliding_window(3)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![vec![1, 2, 3], vec![2, 3, 4], vec![3, 4, 5]]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn sliding_window_early_take_and_upstream_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 10);
    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4, 5])])
        .sliding_window(3)
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![vec![1, 2, 3]]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 10);
    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Err(PipeError::from("boom"))])
        .sliding_window(4)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn sliding_window_uses_custom_sizer() {
    let s_cap = 128;
    let shallow_three = std::mem::size_of::<String>() * 3;
    let (budget, ctx) = string_budget_ctx(shallow_three + 64);

    let err = ChunkedSource::pipe(vec![Ok(vec![
        sized_string(s_cap),
        sized_string(s_cap),
        sized_string(s_cap),
    ])])
    .sliding_window(3)
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// zip
// =========================================================================

#[tokio::test]
async fn zip_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![10u64, 20])]);

    let err = left
        .zip(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn zip_normal_completion_releases_including_leftovers() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 16);

    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4, 5])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![10u64, 20])]);

    let out = left
        .zip(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![(1, 10), (2, 20)]);
    assert!(budget.peak() >= elem * 7);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn zip_early_take_and_upstream_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 16);
    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![10u64]), Ok(vec![20, 30])]);
    let out = left
        .zip(right)
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![(1, 10)]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 16);
    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])]);
    let right = ChunkedSource::<u64>::pipe(vec![Err(PipeError::from("right failed"))]);
    let err = left
        .zip(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "right failed");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn zip_uses_custom_sizers_for_both_sides() {
    let s_cap = 128;
    let shallow_pair = std::mem::size_of::<String>() + std::mem::size_of::<u64>();
    let (budget, ctx) = string_budget_ctx(shallow_pair + 64);

    let left = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap)])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![1u64])]);

    let err = left
        .zip(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = string_budget_ctx(shallow_pair + 64);
    let left = ChunkedSource::pipe(vec![Ok(vec![1u64])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap)])]);

    let err = left
        .zip(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// interleave
// =========================================================================

#[tokio::test]
async fn interleave_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![10u64, 20])]);

    let err = left
        .interleave(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn interleave_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 16);

    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 3, 5])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![2u64, 4])]);

    let out = left
        .interleave(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![1, 2, 3, 4, 5]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn interleave_early_take_and_upstream_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 16);
    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 3, 5, 7])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![2u64, 4, 6, 8])]);
    let out = left
        .interleave(right)
        .take(2)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1, 2]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 16);
    let left = ChunkedSource::pipe(vec![Ok(vec![1u64, 3, 5])]);
    let right = ChunkedSource::pipe(vec![Err(PipeError::from("right failed"))]);
    let err = left
        .interleave(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "right failed");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn interleave_uses_custom_sizer() {
    let s_cap = 128;
    let shallow_two = std::mem::size_of::<String>() * 2;
    let (budget, ctx) = string_budget_ctx(shallow_two + 64);

    let left = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])]);
    let right = ChunkedSource::pipe(vec![Ok(vec![sized_string(4)])]);

    let err = left
        .interleave(right)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// flat_map
// =========================================================================

#[tokio::test]
async fn flat_map_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .flat_map(|x| Pipe::from_iter(vec![x * 10]))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flat_map_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 16);

    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
        .flat_map(|x| Pipe::from_iter(vec![x, x * 10]))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![1, 10, 2, 20, 3, 30]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flat_map_early_take_and_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 16);
    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .flat_map(|x| Pipe::from_iter(vec![x]))
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 16);
    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .flat_map(|x| {
            if x == 2 {
                ChunkedSource::pipe(vec![Err(PipeError::from("inner boom"))])
            } else {
                Pipe::from_iter(vec![x])
            }
        })
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "inner boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flat_map_uses_custom_sizer() {
    let s_cap = 128;
    let shallow_two = std::mem::size_of::<String>() * 2;
    let (budget, ctx) = string_budget_ctx(shallow_two + 64);

    let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])])
        .flat_map(|s| Pipe::from_iter(vec![s.len()]))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// eval_flat_map
// =========================================================================

#[tokio::test]
async fn eval_flat_map_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .eval_flat_map(|x| async move { Ok(Pipe::from_iter(vec![x * 10])) })
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn eval_flat_map_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 16);

    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
        .eval_flat_map(|x| async move { Ok(Pipe::from_iter(vec![x, x * 10])) })
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![1, 10, 2, 20, 3, 30]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn eval_flat_map_early_take_and_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 16);
    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .eval_flat_map(|x| async move { Ok(Pipe::from_iter(vec![x])) })
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 16);
    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .eval_flat_map(|x| async move {
            if x == 2 {
                Err(PipeError::from("eval boom"))
            } else {
                Ok(Pipe::from_iter(vec![x]))
            }
        })
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "eval boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn eval_flat_map_uses_custom_sizer() {
    let s_cap = 128;
    let shallow_two = std::mem::size_of::<String>() * 2;
    let (budget, ctx) = string_budget_ctx(shallow_two + 64);

    let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])])
        .eval_flat_map(|s| async move { Ok(Pipe::from_iter(vec![s.len()])) })
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// flatten
// =========================================================================

#[tokio::test]
async fn flatten_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<Pipe<u64>>();
    let (budget, ctx) = budget_ctx(elem * 2);

    let err = ChunkedSource::pipe(vec![Ok(vec![
        Pipe::from_iter(vec![1u64]),
        Pipe::from_iter(vec![2u64]),
        Pipe::from_iter(vec![3u64]),
    ])])
    .flatten()
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flatten_normal_completion_releases() {
    let elem = std::mem::size_of::<Pipe<u64>>();
    let (budget, ctx) = budget_ctx(elem * 10);

    let out = ChunkedSource::pipe(vec![Ok(vec![
        Pipe::from_iter(vec![1u64, 2]),
        Pipe::from_iter(vec![3, 4]),
    ])])
    .flatten()
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap();

    assert_eq!(out, vec![1, 2, 3, 4]);
    assert!(budget.peak() >= elem * 2);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flatten_early_take_and_error_release() {
    let elem = std::mem::size_of::<Pipe<u64>>();

    let (budget, ctx) = budget_ctx(elem * 10);
    let out = ChunkedSource::pipe(vec![Ok(vec![
        Pipe::from_iter(vec![1u64]),
        Pipe::from_iter(vec![2u64]),
        Pipe::from_iter(vec![3u64]),
    ])])
    .flatten()
    .take(1)
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap();
    assert_eq!(out, vec![1]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 10);
    let err = ChunkedSource::pipe(vec![Ok(vec![
        Pipe::from_iter(vec![1u64]),
        ChunkedSource::pipe(vec![Err(PipeError::from("inner flatten boom"))]),
        Pipe::from_iter(vec![3u64]),
    ])])
    .flatten()
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "inner flatten boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn flatten_uses_custom_sizer() {
    let budget = TrackingBudget::new(150);
    let ctx = Arc::new(
        MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
            .with_sizer::<Pipe<u64>>(|_| 100),
    );

    let err = ChunkedSource::pipe(vec![Ok(vec![
        Pipe::from_iter(vec![1u64]),
        Pipe::from_iter(vec![2u64]),
    ])])
    .flatten()
    .with_memory_budget(ctx)
    .collect()
    .await
    .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

// =========================================================================
// throttle
// =========================================================================

#[tokio::test]
async fn throttle_exceeding_cap_fails_and_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 3);

    let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .throttle(Duration::from_millis(1))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn throttle_normal_completion_releases() {
    let elem = std::mem::size_of::<u64>();
    let (budget, ctx) = budget_ctx(elem * 10);

    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
        .throttle(Duration::from_millis(1))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();

    assert_eq!(out, vec![1, 2, 3]);
    assert!(budget.peak() >= elem * 3);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn throttle_early_take_and_upstream_error_release() {
    let elem = std::mem::size_of::<u64>();

    let (budget, ctx) = budget_ctx(elem * 10);
    let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
        .throttle(Duration::from_millis(1))
        .take(1)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1]);
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);

    let (budget, ctx) = budget_ctx(elem * 10);
    let err = ChunkedSource::pipe(vec![Ok(vec![1u64]), Err(PipeError::from("throttle boom"))])
        .throttle(Duration::from_millis(1))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "throttle boom");
    assert!(budget.peak() > 0);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn throttle_uses_custom_sizer() {
    let s_cap = 128;
    let shallow_two = std::mem::size_of::<String>() * 2;
    let (budget, ctx) = string_budget_ctx(shallow_two + 64);

    let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])])
        .throttle(Duration::from_millis(1))
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

    assert!(matches!(err, PipeError::MemoryExceeded));
    assert_eq!(budget.used(), 0);
}
