mod memory_budget {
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
        let (budget, ctx) = budget_ctx(elem * 10 + std::mem::size_of::<Vec<u64>>() * 3);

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

    // =========================================================================
    // collect
    // =========================================================================

    #[tokio::test]
    async fn collect_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 3);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4])])
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn collect_normal_completion_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 10);

        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4, 5])])
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![1, 2, 3, 4, 5]);
        assert!(budget.peak() >= elem * 5);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn collect_upstream_error_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 10);

        let err = ChunkedSource::pipe(vec![
            Ok(vec![1u64, 2]),
            Err(PipeError::from("collect boom")),
        ])
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

        assert_eq!(err.to_string(), "collect boom");
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn collect_uses_custom_sizer_and_vec_sizer_after_chunks() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str + 16);

        let err = ChunkedSource::pipe(vec![
            Ok(vec![sized_string(s_cap)]),
            Ok(vec![sized_string(s_cap)]),
        ])
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= one_str);
        assert_eq!(budget.used(), 0);

        let one_chunk_vec = std::mem::size_of::<Vec<String>>() + one_str * 2;
        let budget = TrackingBudget::new(one_chunk_vec + 32);
        let ctx = Arc::new(
            MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
                .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity())
                .with_vec_sizer::<String>(),
        );

        let err = ChunkedSource::pipe(vec![
            Ok(vec![sized_string(s_cap), sized_string(s_cap)]),
            Ok(vec![sized_string(s_cap), sized_string(s_cap)]),
        ])
        .chunks(2)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= one_chunk_vec);
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // fold_collect / try_fold_collect
    // =========================================================================

    #[tokio::test]
    async fn fold_collect_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 3);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3, 4])])
            .fold_collect(|mut v| {
                v.reverse();
                v
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fold_collect_normal_completion_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 10);

        let out = ChunkedSource::pipe(vec![Ok(vec![3u64, 1]), Ok(vec![4, 2])])
            .fold_collect(|mut v| {
                v.sort_unstable();
                v
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![1, 2, 3, 4]);
        assert!(budget.peak() >= elem * 4);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fold_collect_early_take_and_error_release() {
        let elem = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(elem * 10);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .fold_collect(|v| v)
            .take(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![1, 2]);
        assert!(budget.peak() >= elem * 4);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 10);
        let err = ChunkedSource::pipe(vec![
            Ok(vec![1u64, 2]),
            Err(PipeError::from("fold upstream")),
        ])
        .fold_collect(|v| v)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "fold upstream");
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 10);
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
            .try_fold_collect::<u64>(|_v| Err(PipeError::from("transform boom")))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "transform boom");
        assert!(budget.peak() >= elem * 3);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fold_collect_uses_custom_sizer() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str + 16);

        let err = ChunkedSource::pipe(vec![
            Ok(vec![sized_string(s_cap)]),
            Ok(vec![sized_string(s_cap)]),
        ])
        .fold_collect(|v| v)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= one_str);
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // top_n
    // =========================================================================

    #[tokio::test]
    async fn top_n_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 2);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .top_n(3, |&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn top_n_evicts_and_stays_within_k_budget() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 3);

        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 5, 2]), Ok(vec![9, 3, 7, 8, 4])])
            .top_n(3, |&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![9, 8, 7]);
        assert_eq!(budget.peak(), elem * 3);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn top_n_early_take_and_upstream_error_release() {
        let elem = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(elem * 10);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 5, 2, 9, 7])])
            .top_n(3, |&x| x)
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![9]);
        assert!(budget.peak() >= elem * 3);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 10);
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Err(PipeError::from("top_n boom"))])
            .top_n(3, |&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "top_n boom");
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn top_n_uses_custom_sizer() {
        let s_small = 16;
        let s_large = 256;
        let two_small = (std::mem::size_of::<String>() + s_small) * 2;
        let (budget, ctx) = string_budget_ctx(two_small + 64);

        let err = ChunkedSource::pipe(vec![Ok(vec![
            sized_string(s_small),
            sized_string(s_small),
            sized_string(s_large),
        ])])
        .top_n(2, |s| s.len())
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // group_adjacent_by
    // =========================================================================

    #[tokio::test]
    async fn group_adjacent_by_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let key = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 2 + key);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 1]), Ok(vec![1, 1])])
            .group_adjacent_by(|&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn group_adjacent_by_normal_completion_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 64);

        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 1, 2]), Ok(vec![2, 2, 3])])
            .group_adjacent_by(|&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![(1, vec![1, 1]), (2, vec![2, 2, 2]), (3, vec![3])]);
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn group_adjacent_by_early_take_and_upstream_error_release() {
        let elem = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(elem * 64);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 1, 2, 2, 3, 3])])
            .group_adjacent_by(|&x| x)
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![(1, vec![1, 1])]);
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 64);
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 1]), Err(PipeError::from("group boom"))])
            .group_adjacent_by(|&x| x)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "group boom");
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn group_adjacent_by_uses_custom_item_and_key_sizers() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str + 32);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 1])])
            .group_adjacent_by(move |_| sized_string(s_cap * 2))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = string_budget_ctx(one_str + 32);
        let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), sized_string(s_cap)])])
            .group_adjacent_by(|s| s.len() as u64)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // fixpoint
    // =========================================================================

    #[tokio::test]
    async fn fixpoint_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 5);

        let err = Pipe::from_iter(vec![1u64])
            .fixpoint(|round| {
                let next: Vec<u64> = round
                    .delta()
                    .iter()
                    .copied()
                    .filter(|&x| x < 10)
                    .map(|x| x + 1)
                    .collect();
                Pipe::from_iter(next)
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fixpoint_normal_completion_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 32);

        let out = Pipe::from_iter(vec![1u64])
            .fixpoint(|round| {
                let next: Vec<u64> = round
                    .delta()
                    .iter()
                    .copied()
                    .filter(|&x| x < 4)
                    .map(|x| x + 1)
                    .collect();
                Pipe::from_iter(next)
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![1, 2, 3, 4]);
        assert!(budget.peak() >= elem * 8);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fixpoint_early_take_and_error_release() {
        let elem = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(elem * 64);
        let out = Pipe::from_iter(vec![1u64])
            .fixpoint(|round| {
                let next: Vec<u64> = round
                    .delta()
                    .iter()
                    .copied()
                    .filter(|&x| x < 10)
                    .map(|x| x + 1)
                    .collect();
                Pipe::from_iter(next)
            })
            .take(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![1, 2]);
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 64);
        let err = Pipe::from_iter(vec![1u64])
            .fixpoint(|_round| ChunkedSource::pipe(vec![Err(PipeError::from("fixpoint boom"))]))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "fixpoint boom");
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn fixpoint_uses_custom_sizer() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str * 2 + 16);

        let err = Pipe::from_iter(vec![sized_string(s_cap)])
            .fixpoint(move |round| {
                let next: Vec<String> = round
                    .delta()
                    .iter()
                    .map(|s| {
                        let mut n = sized_string(s_cap);
                        n.push('b');
                        if s.ends_with('b') { s.clone() } else { n }
                    })
                    .collect();
                Pipe::from_iter(next)
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // distinct
    // =========================================================================

    #[tokio::test]
    async fn distinct_exceeding_cap_fails_and_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 3);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 1, 3, 4])])
            .distinct()
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= elem * 3);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_normal_completion_releases() {
        let elem = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(elem * 16);

        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 1, 3, 2, 4])])
            .distinct()
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![1, 2, 3, 4]);
        assert!(budget.peak() >= elem * 4);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_early_take_and_upstream_error_release() {
        let elem = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(elem * 16);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .distinct()
            .take(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![1, 2]);
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(elem * 16);
        let err = ChunkedSource::pipe(vec![
            Ok(vec![1u64, 2]),
            Err(PipeError::from("distinct boom")),
        ])
        .distinct()
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "distinct boom");
        assert!(budget.peak() >= elem * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_uses_custom_sizer() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str + 16);

        let mut s2 = sized_string(s_cap);
        s2.pop();
        s2.push('b');

        let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(s_cap), s2])])
            .distinct()
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }

    // =========================================================================
    // distinct_by
    // =========================================================================

    #[tokio::test]
    async fn distinct_by_exceeding_cap_fails_and_releases() {
        let key = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(key * 3);

        let err = ChunkedSource::pipe(vec![Ok(vec![10u64, 20, 10, 30, 40])])
            .distinct_by(|&x| x / 10)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert!(budget.peak() >= key * 3);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_by_normal_completion_releases() {
        let key = std::mem::size_of::<u64>();
        let (budget, ctx) = budget_ctx(key * 16);

        let out = ChunkedSource::pipe(vec![Ok(vec![11u64, 22, 13, 34, 25])])
            .distinct_by(|&x| x / 10)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();

        assert_eq!(out, vec![11, 22, 34]);
        assert!(budget.peak() >= key * 3);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_by_early_take_and_upstream_error_release() {
        let key = std::mem::size_of::<u64>();

        let (budget, ctx) = budget_ctx(key * 16);
        let out = ChunkedSource::pipe(vec![Ok(vec![10u64, 20, 30, 40])])
            .distinct_by(|&x| x / 10)
            .take(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![10, 20]);
        assert!(budget.peak() > 0);
        assert_eq!(budget.used(), 0);

        let (budget, ctx) = budget_ctx(key * 16);
        let err = ChunkedSource::pipe(vec![
            Ok(vec![10u64, 20]),
            Err(PipeError::from("distinct_by boom")),
        ])
        .distinct_by(|&x| x / 10)
        .with_memory_budget(ctx)
        .collect()
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "distinct_by boom");
        assert!(budget.peak() >= key * 2);
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn distinct_by_uses_custom_key_sizer() {
        let s_cap = 128;
        let one_str = std::mem::size_of::<String>() + s_cap;
        let (budget, ctx) = string_budget_ctx(one_str + 32);

        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2])])
            .distinct_by(move |&x| {
                let mut s = sized_string(s_cap);
                s.pop();
                s.push(if x == 1 { '1' } else { '2' });
                s
            })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap_err();

        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(budget.used(), 0);
    }
}
