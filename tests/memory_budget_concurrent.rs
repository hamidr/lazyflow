mod memory_budget_concurrent {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use lazyflow::prelude::*;

    struct AtomicBudget {
        cap: usize,
        used: AtomicUsize,
        peak: AtomicUsize,
        charge_calls: AtomicUsize,
        release_calls: AtomicUsize,
        exceeded_calls: AtomicUsize,
    }

    impl AtomicBudget {
        fn new(cap: usize) -> Arc<Self> {
            Arc::new(Self {
                cap,
                used: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                charge_calls: AtomicUsize::new(0),
                release_calls: AtomicUsize::new(0),
                exceeded_calls: AtomicUsize::new(0),
            })
        }

        fn used(&self) -> usize {
            self.used.load(Ordering::SeqCst)
        }

        fn peak(&self) -> usize {
            self.peak.load(Ordering::SeqCst)
        }

        fn charge_calls(&self) -> usize {
            self.charge_calls.load(Ordering::SeqCst)
        }

        fn exceeded_calls(&self) -> usize {
            self.exceeded_calls.load(Ordering::SeqCst)
        }
    }

    impl MemoryBudget for AtomicBudget {
        fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded> {
            self.charge_calls.fetch_add(1, Ordering::SeqCst);
            loop {
                let current = self.used.load(Ordering::SeqCst);
                let next = match current.checked_add(bytes) {
                    Some(n) if n <= self.cap => n,
                    _ => {
                        self.exceeded_calls.fetch_add(1, Ordering::SeqCst);
                        return Err(MemoryExceeded);
                    }
                };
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

    fn shared_ctx(cap: usize) -> (Arc<AtomicBudget>, Arc<MemoryContext>) {
        let budget = AtomicBudget::new(cap);
        let ctx = Arc::new(
            MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
                .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity())
                .with_vec_sizer::<String>()
                .with_pair_sizer::<String, String>(),
        );
        (budget, ctx)
    }

    fn payload(tag: usize, len: usize) -> String {
        let mut s = String::with_capacity(len);
        let ch = (b'a' + (tag % 26) as u8) as char;
        for _ in 0..len {
            s.push(ch);
        }
        s
    }

    async fn assert_settles_to_zero(budget: &AtomicBudget) {
        for _ in 0..200 {
            if budget.used() == 0 {
                return;
            }
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            budget.used(),
            0,
            "budget did not settle to 0 after concurrent tasks completed"
        );
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn new(seed: u64) -> Self {
            Self(seed)
        }

        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn range(&mut self, bound: usize) -> usize {
            (self.next_u64() as usize) % bound
        }

        fn chance(&mut self, num: usize, den: usize) -> bool {
            self.range(den) < num
        }
    }

    fn build_operator_pipe(variant: usize, items: Vec<String>) -> Pipe<String> {
        match variant % 14 {
            0 => Pipe::from_iter(items)
                .chunks(3)
                .map(|batch| batch.into_iter().next().unwrap_or_default()),
            1 => {
                let right = items.clone();
                Pipe::from_iter(items)
                    .zip(Pipe::from_iter(right))
                    .map(|(a, _)| a)
            }
            2 => Pipe::from_iter(items).distinct(),
            3 => Pipe::from_iter(items).fold_collect(|mut v| {
                v.reverse();
                v
            }),
            4 => Pipe::from_iter(items)
                .group_adjacent_by(|s: &String| s.as_bytes().first().copied().unwrap_or(0))
                .map(|(_, group)| group.into_iter().next().unwrap_or_default()),
            5 => Pipe::from_iter(items.into_iter().take(4).collect::<Vec<_>>()).fixpoint_bounded(
                2,
                |round: Round<String>| {
                    let next: Vec<String> = round
                        .delta()
                        .iter()
                        .take(2)
                        .map(|s| format!("{s}!"))
                        .collect();
                    Pipe::from_iter(next)
                },
            ),
            6 => Pipe::from_iter(items),
            7 => Pipe::from_iter(items).prefetch(3),
            8 => {
                let half = items.len() / 2;
                let left = Pipe::from_iter(items[..half].to_vec());
                let right = Pipe::from_iter(items[half..].to_vec());
                Pipe::merge(vec![left, right])
            }
            9 => Pipe::from_iter(items).par_eval_map(3, |s| async move {
                tokio::task::yield_now().await;
                Ok(s)
            }),
            10 => Pipe::from_iter(items).par_eval_map_unordered(3, |s| async move {
                tokio::task::yield_now().await;
                Ok(s)
            }),
            11 => Pipe::from_iter(items)
                .chunks(3)
                .map(Pipe::from_iter)
                .par_join(2),
            12 => Pipe::from_iter(items.into_iter().take(6).collect::<Vec<_>>())
                .switch_map(|s| Pipe::from_iter(vec![s.clone(), s])),
            _ => Pipe::from_iter(items)
                .chunks_timeout(3, Duration::from_millis(5))
                .map(|batch| batch.into_iter().next().unwrap_or_default()),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_phase1_and_phase2_share_one_arena() {
        let cap = 256 * 1024;
        let (budget, ctx) = shared_ctx(cap);

        let mut handles = Vec::new();
        for variant in 0..14 {
            let ctx = Arc::clone(&ctx);
            handles.push(tokio::spawn(async move {
                let items: Vec<String> = (0..12).map(|i| payload(variant + i, 32)).collect();
                let pipe = build_operator_pipe(variant, items).with_memory_budget(ctx);
                let out = pipe.collect().await.expect("generous cap should succeed");
                assert!(!out.is_empty());
            }));
        }

        for handle in handles {
            handle.await.expect("worker task must not panic");
        }

        assert!(budget.charge_calls() > 0);
        assert!(budget.peak() > 0);
        assert!(budget.peak() <= cap);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_tight_shared_cap_never_overshoots() {
        let cap = 1024;
        let (budget, ctx) = shared_ctx(cap);

        let mut handles = Vec::new();
        for idx in 0..28 {
            let ctx = Arc::clone(&ctx);
            handles.push(tokio::spawn(async move {
                let items: Vec<String> = (0..16).map(|i| payload(idx + i, 48)).collect();
                let res = build_operator_pipe(idx, items)
                    .with_memory_budget(ctx)
                    .collect()
                    .await;
                match res {
                    Ok(_) | Err(PipeError::MemoryExceeded) => {}
                    Err(other) => panic!("unexpected error on variant {idx}: {other}"),
                }
            }));
        }

        for handle in handles {
            handle.await.expect("worker task must not panic");
        }

        assert!(budget.exceeded_calls() > 0);
        assert!(budget.peak() <= cap);
        assert_settles_to_zero(&budget).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_outer_wins_multi_tenant_safety() {
        let outer_cap = 128;
        let (outer_budget, outer_ctx) = shared_ctx(outer_cap);
        let (inner_budget, inner_ctx) = shared_ctx(usize::MAX);

        let variants = [0usize, 1, 2, 3, 6, 7, 9, 11, 12];
        let mut handles = Vec::new();
        for &variant in &variants {
            let outer_ctx = Arc::clone(&outer_ctx);
            let inner_ctx = Arc::clone(&inner_ctx);
            handles.push(tokio::spawn(async move {
                let items: Vec<String> = (0..12).map(|i| payload(variant + i, 64)).collect();
                let res = build_operator_pipe(variant, items)
                    .with_memory_budget(inner_ctx)
                    .with_memory_budget(outer_ctx)
                    .collect()
                    .await;
                assert!(
                    matches!(res, Err(PipeError::MemoryExceeded)),
                    "variant {variant} must fail against tight outer cap, got {res:?}"
                );
            }));
        }

        for handle in handles {
            handle.await.expect("worker task must not panic");
        }

        assert_eq!(
            inner_budget.charge_calls(),
            0,
            "inner budget must be ignored when an outer budget is active"
        );
        assert!(outer_budget.exceeded_calls() > 0);
        assert!(outer_budget.peak() <= outer_cap);
        assert_settles_to_zero(&outer_budget).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_randomized_chaos_never_overshoots_or_leaks() {
        let mut rng = SplitMix64::new(0x00AD_0007_CAFE_BABE);
        let caps = [256usize, 512, 1024, 2048];

        for &cap in &caps {
            let (budget, ctx) = shared_ctx(cap);
            let mut handles = Vec::new();

            for task_id in 0..24 {
                let variant = rng.range(14);
                let item_count = 4 + rng.range(16);
                let item_len = 16 + rng.range(80);
                let inject_err = rng.chance(1, 5);
                let err_at = 1 + rng.range(item_count);
                let take_n = if rng.chance(1, 3) {
                    Some(1 + rng.range(item_count))
                } else {
                    None
                };
                let use_cancel = rng.chance(1, 4);
                let cancel_delay_ms = rng.range(6) as u64;
                let use_timeout = rng.chance(1, 4);
                let timeout_ms = 1 + rng.range(8) as u64;
                let abort_after_ms = if rng.chance(1, 5) {
                    Some(rng.range(6) as u64)
                } else {
                    None
                };

                let ctx = Arc::clone(&ctx);
                let handle = tokio::spawn(async move {
                    let items: Vec<String> = (0..item_count)
                        .map(|i| payload(task_id + i, item_len))
                        .collect();

                    let mut pipe = build_operator_pipe(variant, items);

                    if inject_err {
                        let seen = Arc::new(AtomicUsize::new(0));
                        pipe = pipe.try_map(move |s| {
                            if seen.fetch_add(1, Ordering::Relaxed) == err_at {
                                Err(PipeError::Custom("chaos upstream error".into()))
                            } else {
                                Ok(s)
                            }
                        });
                    }

                    if let Some(n) = take_n {
                        pipe = pipe.take(n);
                    }

                    if use_cancel {
                        let token = CancelToken::new();
                        let cancel_token = token.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(cancel_delay_ms)).await;
                            cancel_token.cancel();
                        });
                        pipe = pipe.with_cancel(token);
                    }

                    if use_timeout {
                        pipe = pipe.timeout(Duration::from_millis(timeout_ms));
                    }

                    let _ = pipe.with_memory_budget(ctx).collect().await;
                });

                if let Some(ms) = abort_after_ms {
                    let abort_handle = handle.abort_handle();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        abort_handle.abort();
                    });
                }

                handles.push(handle);
            }

            for handle in handles {
                if let Err(join_err) = handle.await {
                    assert!(join_err.is_cancelled(), "chaos worker panicked: {join_err}");
                }
            }

            assert!(budget.charge_calls() > 0);
            assert!(
                budget.peak() <= cap,
                "peak {} exceeded cap {cap}",
                budget.peak()
            );
            assert_settles_to_zero(&budget).await;
        }
    }
}
