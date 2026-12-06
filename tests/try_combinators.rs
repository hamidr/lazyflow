use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use lazyflow::prelude::*;

fn one_element_chunks(n: i64) -> Pipe<i64> {
    Pipe::from_iter(0..n).flat_map(Pipe::once)
}

#[tokio::test]
async fn try_scan_threads_state_across_chunks_and_changes_type() {
    let out = one_element_chunks(4)
        .try_scan(0i64, |acc, x| {
            *acc += x;
            Ok(format!("sum={}", *acc))
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec!["sum=0", "sum=1", "sum=3", "sum=6"]);
}

#[tokio::test]
async fn try_scan_clones_initial_state_per_pipe_clone() {
    let pipe = Pipe::from_iter(vec![1i64, 2, 3]).try_scan(10i64, |acc, x| {
        *acc += x;
        Ok(*acc)
    });
    let a = pipe.clone().collect().await.unwrap();
    let b = pipe.collect().await.unwrap();
    assert_eq!(a, vec![11, 13, 16]);
    assert_eq!(b, vec![11, 13, 16]);
}

#[tokio::test]
async fn try_scan_short_circuits_on_err_without_calling_further() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let emitted = Mutex::new(Vec::new());
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .try_scan(0i64, move |acc, x| {
            seen.fetch_add(1, Ordering::SeqCst);
            if x == 2 {
                Err(PipeError::from("two"))
            } else {
                *acc += x;
                Ok(*acc)
            }
        })
        .for_each(|x| emitted.lock().unwrap().push(x))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "two");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(emitted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn try_scan_on_empty_stream_never_invokes_closure() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = Pipe::<i64>::empty()
        .try_scan(0i64, move |acc, x| {
            seen.fetch_add(1, Ordering::SeqCst);
            *acc += x;
            Ok(*acc)
        })
        .collect()
        .await
        .unwrap();
    assert!(out.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn try_take_while_stops_at_first_false_across_chunks() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = one_element_chunks(10)
        .try_take_while(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(*x < 4)
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![0, 1, 2, 3]);
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn try_take_while_stops_at_first_false_within_chunk() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = Pipe::from_iter(vec![1i64, 2, 3, 4, 5])
        .try_take_while(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(*x < 3)
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn try_take_while_short_circuits_on_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .try_take_while(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            if *x == 2 {
                Err(PipeError::from("boom"))
            } else {
                Ok(true)
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "boom");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn try_skip_while_skips_prefix_and_stops_calling_predicate() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let out = one_element_chunks(6)
        .try_skip_while(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(*x < 3)
        })
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![3, 4, 5]);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn try_skip_while_short_circuits_on_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let err = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .try_skip_while(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            if *x == 2 {
                Err(PipeError::from("skip-boom"))
            } else {
                Ok(true)
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "skip-boom");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn try_skip_while_all_skipped_yields_empty() {
    let out = one_element_chunks(5)
        .try_skip_while(|_| Ok(true))
        .collect()
        .await
        .unwrap();
    assert!(out.is_empty());
}
