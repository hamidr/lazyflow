use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lazyflow::prelude::*;

fn one_element_chunks(n: i64) -> Pipe<i64> {
    Pipe::from_iter(0..n).flat_map(Pipe::once)
}

#[tokio::test]
async fn eval_filter_map_emits_some_drops_none_and_changes_type() {
    let out = one_element_chunks(6)
        .eval_filter_map(|x| async move {
            if x % 2 == 0 {
                Ok(Some(format!("even:{x}")))
            } else {
                Ok(None)
            }
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec!["even:0", "even:2", "even:4"]);
}

#[tokio::test]
async fn eval_filter_map_short_circuits_on_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .eval_filter_map(move |x| {
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                if x == 2 {
                    Err(PipeError::from("efm-err"))
                } else {
                    Ok(Some(x))
                }
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "efm-err");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn eval_flat_map_flattens_sub_pipes_in_order() {
    let out = Pipe::from_iter(vec![1i64, 2, 3])
        .eval_flat_map(|x| async move { Ok(Pipe::from_iter(vec![x, x * 10])) })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1, 10, 2, 20, 3, 30]);
}

#[tokio::test]
async fn eval_flat_map_is_lazy_per_outer_element() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = Pipe::from_iter(vec![1i64, 2, 3, 4, 5])
        .eval_flat_map(move |x| {
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(Pipe::from_iter(vec![x * 10, x * 10 + 1]))
            }
        })
        .take(2)
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![10, 11]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn eval_flat_map_surfaces_outer_fn_err_and_inner_pipe_err() {
    let err = Pipe::from_iter(vec![1i64, 2, 3])
        .eval_flat_map(|x| async move {
            if x == 2 {
                Err(PipeError::from("outer-err"))
            } else {
                Ok(Pipe::once(x))
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "outer-err");

    let inner_err = Pipe::from_iter(vec![1i64, 2])
        .eval_flat_map(|x| async move {
            Ok(Pipe::once(x).try_map(|v| {
                if v == 2 {
                    Err(PipeError::from("inner-err"))
                } else {
                    Ok(v)
                }
            }))
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(inner_err.to_string(), "inner-err");
}

#[tokio::test]
async fn eval_take_while_stops_at_first_false_and_on_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = one_element_chunks(8)
        .eval_take_while(move |x| {
            let v = *x;
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(v < 3)
            }
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![0, 1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    let err_calls = Arc::new(AtomicUsize::new(0));
    let seen_err = Arc::clone(&err_calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .eval_take_while(move |x| {
            let v = *x;
            let seen = Arc::clone(&seen_err);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                if v == 2 {
                    Err(PipeError::from("etw-err"))
                } else {
                    Ok(true)
                }
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "etw-err");
    assert_eq!(err_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn eval_skip_while_skips_prefix_then_passes_without_calling_fn() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = one_element_chunks(6)
        .eval_skip_while(move |x| {
            let v = *x;
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(v < 3)
            }
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![3, 4, 5]);
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    let err_calls = Arc::new(AtomicUsize::new(0));
    let seen_err = Arc::clone(&err_calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .eval_skip_while(move |x| {
            let v = *x;
            let seen = Arc::clone(&seen_err);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                if v == 2 {
                    Err(PipeError::from("esw-err"))
                } else {
                    Ok(true)
                }
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "esw-err");
    assert_eq!(err_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn eval_scan_threads_state_across_chunks_and_clones() {
    let pipe = one_element_chunks(4).eval_scan(10i64, |acc, x| async move {
        let next = acc + x;
        Ok((next, format!("v={next}")))
    });
    let a = pipe.clone().collect().await.unwrap();
    let b = pipe.collect().await.unwrap();
    assert_eq!(a, vec!["v=10", "v=11", "v=13", "v=16"]);
    assert_eq!(b, vec!["v=10", "v=11", "v=13", "v=16"]);
}

#[tokio::test]
async fn eval_scan_short_circuits_on_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .eval_scan(0i64, move |acc, x| {
            let seen = Arc::clone(&seen);
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                if x == 2 {
                    Err(PipeError::from("escan-err"))
                } else {
                    let next = acc + x;
                    Ok((next, next))
                }
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "escan-err");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn eval_fold_accumulates_and_short_circuits_on_err() {
    let sum = one_element_chunks(5)
        .eval_fold(0i64, |acc, x| async move { Ok(acc + x) })
        .await
        .unwrap();
    assert_eq!(sum, 10);

    let mut calls = 0usize;
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .eval_fold(0i64, |acc, x| {
            calls += 1;
            async move {
                if x == 3 {
                    Err(PipeError::from("efold-err"))
                } else {
                    Ok(acc + x)
                }
            }
        })
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "efold-err");
    assert_eq!(calls, 3);
}
