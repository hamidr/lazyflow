use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use lazyflow::prelude::*;

fn one_element_chunks(n: i64) -> Pipe<i64> {
    Pipe::from_iter(0..n).flat_map(Pipe::once)
}

#[tokio::test]
async fn try_filter_map_emits_every_ok_some() {
    let out = Pipe::from_iter(vec![1i64, 2, 3])
        .try_filter_map(|x| Ok(Some(x * 10)))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![10, 20, 30]);
}

#[tokio::test]
async fn try_filter_map_may_change_the_element_type() {
    let out = Pipe::from_iter(vec![1i64, 2])
        .try_filter_map(|x| Ok(Some(x.to_string())))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec!["1".to_string(), "2".to_string()]);
}

#[tokio::test]
async fn try_filter_map_drops_every_ok_none() {
    let out = Pipe::from_iter(vec![1i64, 2, 3, 4, 5])
        .try_filter_map(|x| Ok((x % 2 == 1).then_some(x)))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![1, 3, 5]);
}

#[tokio::test]
async fn try_filter_map_surfaces_an_err_at_the_pull() {
    let err = Pipe::from_iter(vec![1i64, 2, 3])
        .try_filter_map(|x| {
            if x == 2 {
                Err(PipeError::Custom("two".into()))
            } else {
                Ok(Some(x))
            }
        })
        .collect()
        .await
        .unwrap_err();
    assert!(
        matches!(&err, PipeError::Custom(e) if e.to_string() == "two"),
        "{err:?}"
    );
}

#[tokio::test]
async fn try_filter_map_does_not_run_after_an_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let result = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .try_filter_map(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            match x {
                1 => Ok(None),
                2 => Err(PipeError::Custom("two".into())),
                _ => Ok(Some(x)),
            }
        })
        .collect()
        .await;
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn try_filter_map_emits_nothing_after_an_err() {
    let emitted = Mutex::new(Vec::new());
    let err = one_element_chunks(6)
        .try_filter_map(|x| {
            if x == 3 {
                Err(PipeError::Custom("three".into()))
            } else {
                Ok(Some(x))
            }
        })
        .for_each(|x| emitted.lock().unwrap().push(x))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, PipeError::Custom(e) if e.to_string() == "three"),
        "{err:?}"
    );
    assert_eq!(*emitted.lock().unwrap(), vec![0, 1, 2]);
}

#[tokio::test]
async fn try_filter_map_drops_across_chunk_boundaries() {
    let out = one_element_chunks(10)
        .try_filter_map(|x| Ok((x % 3 == 0).then_some(x)))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![0, 3, 6, 9]);
}

#[test]
fn try_filter_map_dropping_a_long_run_does_not_recurse() {
    const N: i64 = 100_000;
    let out = std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(
                    one_element_chunks(N)
                        .try_filter_map(|x| Ok((x == N - 1).then_some(x)))
                        .collect(),
                )
        })
        .unwrap()
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(out, vec![N - 1]);
}

#[tokio::test]
async fn try_filter_map_discards_the_oks_before_an_err_in_the_same_chunk() {
    let emitted = Mutex::new(Vec::new());
    let err = Pipe::from_iter(vec![1i64, 2, 3])
        .try_filter_map(|x| {
            if x == 3 {
                Err(PipeError::Custom("three".into()))
            } else {
                Ok(Some(x))
            }
        })
        .for_each(|x| emitted.lock().unwrap().push(x))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, PipeError::Custom(e) if e.to_string() == "three"),
        "{err:?}"
    );
    assert!(emitted.lock().unwrap().is_empty());
}
