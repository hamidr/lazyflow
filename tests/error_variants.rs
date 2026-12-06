//! Failures a caller handles differently get their own `PipeError`
//! variant, so a caller matches on the variant rather than the message.

use lazyflow::prelude::*;
use std::time::Duration;

fn panics_at_two() -> Pipe<i64> {
    Pipe::from_iter(vec![1i64, 2, 3]).map(|x| {
        if x == 2 {
            panic!("boom at two");
        }
        x
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_producer_panic_is_a_panicked_error_carrying_the_message() {
    let err = panics_at_two().prefetch(1).collect().await.unwrap_err();
    assert!(
        matches!(&err, PipeError::Panicked(m) if m.contains("boom at two")),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_panic_is_a_panicked_error() {
    let err = Pipe::from_iter(vec![1i64, 2])
        .par_eval_map(2, |x| async move {
            if x == 2 {
                panic!("boom at two");
            }
            Ok(x)
        })
        .collect()
        .await
        .unwrap_err();
    assert!(matches!(err, PipeError::Panicked(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_fan_out_branch_sees_the_same_variant() {
    for branch in panics_at_two().broadcast(2, 4) {
        let err = tokio::spawn(branch.collect()).await.unwrap().unwrap_err();
        assert!(matches!(err, PipeError::Panicked(_)), "{err:?}");
    }
}

#[tokio::test]
async fn a_pull_past_its_deadline_is_a_timeout_error() {
    let slow: Pipe<i64> = Pipe::generate(|_tx| async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok(())
    });
    let err = slow
        .timeout(Duration::from_millis(5))
        .collect()
        .await
        .unwrap_err();
    assert!(matches!(err, PipeError::Timeout), "{err:?}");
}

fn endless() -> Pipe<i64> {
    Pipe::iterate(0i64, |x| x + 1).eval_map(|x| async move {
        tokio::time::sleep(Duration::from_millis(1)).await;
        Ok(x)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_failure_reaches_the_main_pipe_as_the_same_variant() {
    let background: Pipe<i64> = Pipe::generate(|_tx| async move { Err(PipeError::Timeout) });
    let err = endless()
        .concurrently(background)
        .collect()
        .await
        .unwrap_err();
    assert!(matches!(err, PipeError::Timeout), "{err:?}");
}

#[derive(Debug, PartialEq, Eq)]
struct Disk;
impl std::fmt::Display for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("disk full")
    }
}
impl std::error::Error for Disk {}

#[derive(Debug, PartialEq, Eq)]
struct OtherErr;
impl std::fmt::Display for OtherErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("other")
    }
}
impl std::error::Error for OtherErr {}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_custom_error_stays_reachable_through_source() {
    use std::error::Error;
    let background: Pipe<i64> =
        Pipe::generate(|_tx| async move { Err(PipeError::Custom(Box::new(Disk))) });
    let err = endless()
        .concurrently(background)
        .collect()
        .await
        .unwrap_err();
    let mut cause: Option<&(dyn Error + 'static)> = Some(&err);
    let mut found = false;
    while let Some(c) = cause {
        found |= c.is::<Disk>();
        cause = c.source();
    }
    assert!(found, "the original error is in the source chain: {err:?}");
}

#[test]
fn pipe_error_custom_and_downcast_ref_match_concrete_type() {
    let err = PipeError::custom(Disk);
    assert_eq!(err.downcast_ref::<Disk>(), Some(&Disk));
    assert_eq!(err.downcast_ref::<OtherErr>(), None);
}

#[test]
fn pipe_error_downcast_ref_is_none_for_non_custom_variants() {
    assert_eq!(PipeError::Closed.downcast_ref::<Disk>(), None);
    assert_eq!(PipeError::Timeout.downcast_ref::<Disk>(), None);
    assert_eq!(PipeError::RetryExhausted.downcast_ref::<Disk>(), None);
    assert_eq!(
        PipeError::Panicked("boom".into()).downcast_ref::<Disk>(),
        None
    );
    let io_err = PipeError::Io(std::io::Error::other("io"));
    assert!(io_err.downcast_ref::<std::io::Error>().is_none());
}

#[test]
fn pipe_error_downcast_extracts_owned_error_on_match() {
    let err = PipeError::custom(Disk);
    assert_eq!(err.downcast::<Disk>().unwrap(), Disk);
}

#[test]
fn pipe_error_downcast_returns_err_self_on_mismatch() {
    let err = PipeError::custom(Disk);
    let back = err.downcast::<OtherErr>().unwrap_err();
    assert_eq!(back.downcast_ref::<Disk>(), Some(&Disk));

    let closed = PipeError::Closed.downcast::<Disk>().unwrap_err();
    assert!(matches!(closed, PipeError::Closed));
}
