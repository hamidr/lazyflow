use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lazyflow::prelude::*;

#[tokio::test]
async fn try_map_maps_every_ok_element() {
    let out = Pipe::from_iter(vec![1i64, 2, 3])
        .try_map(|x| Ok(x * 10))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec![10, 20, 30]);
}

#[tokio::test]
async fn try_map_may_change_the_element_type() {
    let out = Pipe::from_iter(vec![1i64, 2])
        .try_map(|x| Ok(x.to_string()))
        .collect()
        .await
        .unwrap();
    assert_eq!(out, vec!["1".to_string(), "2".to_string()]);
}

#[tokio::test]
async fn try_map_surfaces_an_err_at_the_pull() {
    let err = Pipe::from_iter(vec![1i64, 2, 3])
        .try_map(|x| {
            if x == 2 {
                Err(PipeError::Custom("two".into()))
            } else {
                Ok(x)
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
async fn try_map_does_not_run_after_an_err() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let result = Pipe::from_iter(vec![1i64, 2, 3, 4])
        .try_map(move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            if x == 2 {
                Err(PipeError::Custom("two".into()))
            } else {
                Ok(x)
            }
        })
        .collect()
        .await;
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn try_map_discards_the_oks_before_an_err_in_the_same_chunk() {
    let emitted = std::sync::Mutex::new(Vec::new());
    let err = Pipe::from_iter(vec![1i64, 2, 3])
        .try_map(|x| {
            if x == 3 {
                Err(PipeError::Custom("three".into()))
            } else {
                Ok(x)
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
