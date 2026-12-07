mod memory_budget_channels {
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

    async fn assert_settles_to_zero(budget: &TrackingBudget) {
        for _ in 0..100 {
            if budget.used() == 0 {
                return;
            }
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            budget.used(),
            0,
            "budget did not settle to 0 after async cleanup"
        );
    }

    // -----------------------------------------------------------------------
    // 1. prefetch
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn prefetch_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3]), Ok(vec![4u64, 5])])
            .prefetch(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![1, 2, 3, 4, 5]);
        assert!(budget.peak() >= 3 * std::mem::size_of::<u64>());
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn prefetch_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .prefetch(2)
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn prefetch_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let chunks = (0..10).map(|i| Ok(vec![i as u64; 4])).collect();
        let out = ChunkedSource::pipe(chunks)
            .prefetch(8)
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn prefetch_custom_sizer_respected() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size);
        let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(64), sized_string(64)])])
            .prefetch(2)
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 2. merge
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn merge_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let p1 = ChunkedSource::pipe(vec![Ok(vec![1u64, 2]), Ok(vec![3u64])]);
        let p2 = ChunkedSource::pipe(vec![Ok(vec![10u64, 20]), Ok(vec![30u64])]);
        let mut out = Pipe::merge(vec![p1, p2])
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        out.sort();
        assert_eq!(out, vec![1, 2, 3, 10, 20, 30]);
        assert!(budget.peak() >= 2 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn merge_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let p1 = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])]);
        let p2 = ChunkedSource::pipe(vec![Ok(vec![5u64, 6, 7, 8])]);
        let err = Pipe::merge(vec![p1, p2])
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn merge_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let p1 = ChunkedSource::pipe((0..8).map(|i| Ok(vec![i as u64; 4])).collect());
        let p2 = ChunkedSource::pipe((0..8).map(|i| Ok(vec![(i + 100) as u64; 4])).collect());
        let out = Pipe::merge(vec![p1, p2])
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn merge_custom_sizer_respected() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size);
        let p1 = ChunkedSource::pipe(vec![Ok(vec![sized_string(64), sized_string(64)])]);
        let p2 = ChunkedSource::pipe(vec![Ok(vec![sized_string(64)])]);
        let err = Pipe::merge(vec![p1, p2])
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 3. broadcast & broadcast_through
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn broadcast_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let branches =
            ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3]), Ok(vec![4u64, 5])]).broadcast(2, 4);
        let mut iter = branches.into_iter();
        let b0 = iter.next().unwrap().with_memory_budget(Arc::clone(&ctx));
        let b1 = iter.next().unwrap().with_memory_budget(ctx);
        let (r0, r1) = tokio::join!(b0.collect(), b1.collect());
        assert_eq!(r0.unwrap(), vec![1, 2, 3, 4, 5]);
        assert_eq!(r1.unwrap(), vec![1, 2, 3, 4, 5]);
        assert!(budget.peak() >= 3 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn broadcast_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let branches = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .with_memory_budget(ctx)
            .broadcast(2, 4);
        let mut iter = branches.into_iter();
        let b0 = iter.next().unwrap();
        let b1 = iter.next().unwrap();
        let (r0, r1) = tokio::join!(b0.for_each(|_| {}), b1.for_each(|_| {}));
        assert!(matches!(r0, Err(PipeError::MemoryExceeded)));
        assert!(matches!(r1, Err(PipeError::MemoryExceeded)));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn broadcast_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let chunks = (0..10).map(|i| Ok(vec![i as u64; 4])).collect();
        let branches = ChunkedSource::pipe(chunks).broadcast(2, 8);
        let mut iter = branches.into_iter();
        let b0 = iter
            .next()
            .unwrap()
            .take(1)
            .with_memory_budget(Arc::clone(&ctx));
        let b1 = iter.next().unwrap().take(1).with_memory_budget(ctx);
        let (r0, r1) = tokio::join!(b0.collect(), b1.collect());
        assert_eq!(r0.unwrap().len(), 1);
        assert_eq!(r1.unwrap().len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn broadcast_through_enforces_cap_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let mut out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
            .broadcast_through(
                4,
                vec![
                    Box::new(|p| p.map(|x| x * 10)),
                    Box::new(|p| p.map(|x| x * 100)),
                ],
            )
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        out.sort();
        assert_eq!(out, vec![10, 20, 30, 100, 200, 300]);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;

        let (budget2, ctx2) = budget_ctx(2 * std::mem::size_of::<u64>());
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .broadcast_through(4, vec![Box::new(|p| p), Box::new(|p| p)])
            .with_memory_budget(ctx2)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget2).await;
    }

    // -----------------------------------------------------------------------
    // 4. partition
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn partition_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let parts =
            ChunkedSource::pipe(vec![Ok(vec![0u64, 1, 2, 3, 4, 5])]).partition(2, 4, |x| *x);
        let mut iter = parts.into_iter();
        let p0 = iter.next().unwrap().with_memory_budget(Arc::clone(&ctx));
        let p1 = iter.next().unwrap().with_memory_budget(ctx);
        let (r0, r1) = tokio::join!(p0.collect(), p1.collect());
        assert_eq!(r0.unwrap(), vec![0, 2, 4]);
        assert_eq!(r1.unwrap(), vec![1, 3, 5]);
        assert!(budget.peak() >= 3 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn partition_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let parts = ChunkedSource::pipe(vec![Ok(vec![0u64, 2, 4, 6])]).partition(2, 4, |x| *x);
        let mut iter = parts.into_iter();
        let p0 = iter.next().unwrap().with_memory_budget(Arc::clone(&ctx));
        let p1 = iter.next().unwrap().with_memory_budget(ctx);
        let (r0, r1) = tokio::join!(p0.for_each(|_| {}), p1.for_each(|_| {}));
        assert!(matches!(r0, Err(PipeError::MemoryExceeded)));
        assert!(matches!(r1, Err(PipeError::MemoryExceeded)));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn partition_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let chunks = (0..10)
            .map(|i| Ok(vec![(i * 2) as u64, (i * 2 + 1) as u64]))
            .collect();
        let parts = ChunkedSource::pipe(chunks).partition(2, 8, |x| *x);
        let mut iter = parts.into_iter();
        let p0 = iter
            .next()
            .unwrap()
            .take(1)
            .with_memory_budget(Arc::clone(&ctx));
        let p1 = iter.next().unwrap().take(1).with_memory_budget(ctx);
        let (r0, r1) = tokio::join!(p0.collect(), p1.collect());
        assert_eq!(r0.unwrap().len(), 1);
        assert_eq!(r1.unwrap().len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 5. chunks_timeout
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn chunks_timeout_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4, 5])])
            .chunks_timeout(2, Duration::from_secs(5))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![vec![1, 2], vec![3, 4], vec![5]]);
        assert!(budget.peak() >= 5 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn chunks_timeout_exceeds_cap_in_progress_batch_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64]), Ok(vec![2u64]), Ok(vec![3u64])])
            .chunks_timeout(4, Duration::from_secs(5))
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn chunks_timeout_early_drop_releases_unread_batches() {
        let (budget, ctx) = budget_ctx(4096);
        let chunks = (0..10).map(|i| Ok(vec![i as u64; 3])).collect();
        let out = ChunkedSource::pipe(chunks)
            .chunks_timeout(2, Duration::from_secs(5))
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn chunks_timeout_custom_sizer_respected() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size);
        let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(64), sized_string(64)])])
            .chunks_timeout(2, Duration::from_secs(5))
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 6. debounce
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn debounce_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3])])
            .debounce(Duration::from_millis(10))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![3]);
        assert!(budget.peak() >= std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn debounce_exceeds_cap_and_releases() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size - 1);
        let err = ChunkedSource::pipe(vec![Ok(vec![sized_string(64)])])
            .debounce(Duration::from_millis(10))
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn debounce_early_drop_releases_pending_item() {
        let (budget, ctx) = budget_ctx(4096);
        let pipe = Pipe::from_iter(0u64..100)
            .eval_map(|x| async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(x)
            })
            .debounce(Duration::from_millis(5))
            .take(1)
            .with_memory_budget(ctx);
        let out = pipe.collect().await.unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 7. switch_map
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn switch_map_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let out = Pipe::from_iter(vec![1u64])
            .switch_map(|x| ChunkedSource::pipe(vec![Ok(vec![x, x + 1, x + 2])]))
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![1, 2, 3]);
        assert!(budget.peak() >= 3 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn switch_map_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let err = Pipe::from_iter(vec![1u64])
            .switch_map(|x| ChunkedSource::pipe(vec![Ok(vec![x, x + 1, x + 2, x + 3])]))
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn switch_map_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let out = Pipe::from_iter(vec![1u64])
            .switch_map(|_| ChunkedSource::pipe((0..10).map(|i| Ok(vec![i as u64; 4])).collect()))
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 8. par_eval_map
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn par_eval_map_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .par_eval_map(2, |x| async move { Ok(x * 10) })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![10, 20, 30, 40]);
        assert!(budget.peak() >= 4 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_eval_map_exceeds_cap_on_input_queue_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .par_eval_map(2, |x| async move { Ok(x) })
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_eval_map_exceeds_cap_on_output_custom_sizer_and_releases() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size - 1);
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64])])
            .par_eval_map(2, |_| async move { Ok(sized_string(64)) })
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_eval_map_early_drop_releases_unread_results() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok((0u64..20).collect())])
            .par_eval_map(4, |x| async move { Ok(x * 2) })
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out, vec![0]);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 9. par_eval_map_unordered
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn par_eval_map_unordered_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let mut out = ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])
            .par_eval_map_unordered(2, |x| async move { Ok(x * 10) })
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        out.sort();
        assert_eq!(out, vec![10, 20, 30, 40]);
        assert!(budget.peak() >= std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_eval_map_unordered_exceeds_cap_and_releases() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size - 1);
        let err = ChunkedSource::pipe(vec![Ok(vec![1u64])])
            .par_eval_map_unordered(2, |_| async move { Ok(sized_string(64)) })
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_eval_map_unordered_early_drop_releases_unread_results() {
        let (budget, ctx) = budget_ctx(4096);
        let out = ChunkedSource::pipe(vec![Ok((0u64..20).collect())])
            .par_eval_map_unordered(4, |x| async move { Ok(x * 2) })
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    // -----------------------------------------------------------------------
    // 10. par_join & par_join_unbounded
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn par_join_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let inner = vec![
            ChunkedSource::pipe(vec![Ok(vec![1u64, 2])]),
            ChunkedSource::pipe(vec![Ok(vec![3u64, 4])]),
        ];
        let mut out = Pipe::from_iter(inner)
            .par_join(2)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        out.sort();
        assert_eq!(out, vec![1, 2, 3, 4]);
        assert!(budget.peak() >= 2 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let inner = vec![ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])];
        let err = Pipe::from_iter(inner)
            .par_join(2)
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let inner: Vec<Pipe<u64>> = (0..4)
            .map(|_| ChunkedSource::pipe((0..8).map(|i| Ok(vec![i as u64; 4])).collect()))
            .collect();
        let out = Pipe::from_iter(inner)
            .par_join(4)
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_unbounded_normal_completion_charges_and_releases() {
        let (budget, ctx) = budget_ctx(4096);
        let inner = vec![
            ChunkedSource::pipe(vec![Ok(vec![1u64, 2])]),
            ChunkedSource::pipe(vec![Ok(vec![3u64, 4])]),
        ];
        let mut out = Pipe::from_iter(inner)
            .par_join_unbounded()
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        out.sort();
        assert_eq!(out, vec![1, 2, 3, 4]);
        assert!(budget.peak() >= 2 * std::mem::size_of::<u64>());
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_unbounded_exceeds_cap_and_releases() {
        let (budget, ctx) = budget_ctx(2 * std::mem::size_of::<u64>());
        let inner = vec![ChunkedSource::pipe(vec![Ok(vec![1u64, 2, 3, 4])])];
        let err = Pipe::from_iter(inner)
            .par_join_unbounded()
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_unbounded_early_drop_releases_unread_chunks() {
        let (budget, ctx) = budget_ctx(4096);
        let inner: Vec<Pipe<u64>> = (0..4)
            .map(|_| ChunkedSource::pipe((0..8).map(|i| Ok(vec![i as u64; 4])).collect()))
            .collect();
        let out = Pipe::from_iter(inner)
            .par_join_unbounded()
            .take(1)
            .with_memory_budget(ctx)
            .collect()
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert!(budget.peak() > 0);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test]
    async fn par_join_custom_sizer_respected() {
        let elem_size = std::mem::size_of::<String>() + 64;
        let (budget, ctx) = string_budget_ctx(elem_size);
        let inner = vec![ChunkedSource::pipe(vec![Ok(vec![
            sized_string(64),
            sized_string(64),
        ])])];
        let err = Pipe::from_iter(inner)
            .par_join(2)
            .with_memory_budget(ctx)
            .for_each(|_| {})
            .await
            .unwrap_err();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_settles_to_zero(&budget).await;
    }
}
