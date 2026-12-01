//! Stack-safety tests for trampoline pull execution on a 256 KiB thread stack.

use std::time::Duration;

use lazyflow::prelude::*;

const SMALL_STACK_BYTES: usize = 256 * 1024;

fn run_on_small_stack<F, Fut>(name: &str, f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let handle = std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(SMALL_STACK_BYTES)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio current_thread runtime");
            rt.block_on(f());
        })
        .expect("spawn small-stack thread");
    handle.join().expect("small-stack test thread panicked");
}

#[test]
fn trampoline_deep_linear_10000_on_256k_stack() {
    run_on_small_stack("trampoline_linear_10k", || async {
        let mut pipe: Pipe<i64> = Pipe::from_iter(0..20_i64);
        let stages = 10_000;
        let mut expected_delta = 0_i64;
        for i in 0..stages {
            pipe = match i % 6 {
                0 => {
                    expected_delta += 1;
                    pipe.map(|x| x + 1)
                }
                1 => pipe.filter(|x| *x >= 0),
                2 => pipe.take(100),
                3 => pipe.skip(0),
                4 => pipe.scan(0_i64, |acc, x| {
                    *acc += 1;
                    x
                }),
                _ => pipe.enumerate().map(|(_, x)| x),
            };
        }
        let out = pipe.clone().collect().await.unwrap();
        drop(pipe);
        assert_eq!(out.len(), 20);
        assert_eq!(out[0], expected_delta);
        assert_eq!(out[19], 19 + expected_delta);
    });
}

#[test]
fn trampoline_deep_zip_and_chain_2000_on_256k_stack() {
    run_on_small_stack("trampoline_zip_chain_2k", || async {
        let mut zipped = Pipe::once(0_i64);
        for _ in 0..2_000 {
            zipped = zipped.zip(Pipe::once(1_i64)).map(|(a, b)| a + b);
        }
        let zip_out = zipped.clone().collect().await.unwrap();
        drop(zipped);
        assert_eq!(zip_out, vec![2_000]);

        let mut chained = Pipe::empty();
        for i in 0..2_000_i64 {
            chained = chained.chain(Pipe::once(i));
        }
        let chain_out = chained.clone().collect().await.unwrap();
        drop(chained);
        assert_eq!(chain_out.len(), 2_000);
        assert_eq!(chain_out[0], 0);
        assert_eq!(chain_out[1_999], 1_999);
    });
}

fn recursive_flat_map(depth: usize) -> Pipe<usize> {
    if depth == 0 {
        Pipe::once(0)
    } else {
        Pipe::once(depth).flat_map(move |d| recursive_flat_map(d - 1))
    }
}

#[test]
fn trampoline_deep_flat_map_2000_on_256k_stack() {
    run_on_small_stack("trampoline_flat_map_2k", || async {
        let pipe = recursive_flat_map(2_000);
        let out = pipe.clone().collect().await.unwrap();
        drop(pipe);
        assert_eq!(out, vec![0]);
    });
}

#[test]
fn trampoline_deep_timeout_2000_on_256k_stack() {
    run_on_small_stack("trampoline_timeout_2k", || async {
        let mut pipe = Pipe::once(42_i64);
        for _ in 0..2_000 {
            pipe = pipe.timeout(Duration::from_secs(30));
        }
        let out = pipe.clone().collect().await.unwrap();
        drop(pipe);
        assert_eq!(out, vec![42]);

        let mut timed_out: Pipe<i64> = Pipe::generate(|_tx| std::future::pending());
        for _ in 0..2_000 {
            timed_out = timed_out.timeout(Duration::from_millis(5));
        }
        let err = timed_out.collect().await;
        assert!(matches!(err, Err(PipeError::Timeout)), "{err:?}");
    });
}

#[test]
fn trampoline_deep_concurrently_on_256k_stack() {
    run_on_small_stack("trampoline_concurrently_500", || async {
        let mut pipe = Pipe::once(7_i64);
        for _ in 0..500 {
            pipe = pipe.concurrently(Pipe::empty());
        }
        let out = pipe.clone().collect().await.unwrap();
        drop(pipe);
        assert_eq!(out, vec![7]);

        let mut failing: Pipe<i64> = Pipe::generate(|_tx| std::future::pending());
        for _ in 0..500 {
            failing = failing.concurrently(Pipe::empty());
        }
        let failing = failing.concurrently(Pipe::generate(|_tx| async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Err(PipeError::Timeout)
        }));
        let err = failing.collect().await;
        assert!(matches!(err, Err(PipeError::Timeout)), "{err:?}");
    });
}
