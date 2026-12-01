//! Lightweight observability for pipe stages.
//!
//! [`Pipe::meter_with`](crate::pipeline::Pipe::meter_with) inserts a monitoring point that reports element
//! counts and errors to a callback, without adding external dependencies.
//!
//! ```ignore
//! let pipe = Pipe::from_iter(1..=1000)
//!     .filter(|x| x % 2 == 0)
//!     .meter(|stats| println!("{}: {} elements in {} chunks", stats.name, stats.elements, stats.chunks))
//!     .map(|x| x * 10);
//! ```

use std::marker::PhantomData;

use crate::trampoline::{StepAction, StepInput, StepOperator, pack_chunk, unpack_chunk};

/// Statistics reported by a metered pipe stage.
#[derive(Debug, Clone)]
pub struct MeterStats {
    /// Name of the metered stage.
    pub name: String,
    /// Total elements seen so far.
    pub elements: u64,
    /// Total chunks pulled so far.
    pub chunks: u64,
    /// Whether the stream has completed.
    pub completed: bool,
    /// Whether the stream ended with an error.
    pub errored: bool,
}

pub(crate) struct PullMeter<B: Send + 'static> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) on_chunk: Box<dyn Fn(&MeterStats) + Send>,
    pub(crate) stats: MeterStats,
    pub(crate) _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> StepOperator for PullMeter<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                self.stats.elements += items.len() as u64;
                self.stats.chunks += 1;
                (self.on_chunk)(&self.stats);
                StepAction::Emit(Some(pack_chunk(items)))
            }
            StepInput::Chunk(None) => {
                self.stats.completed = true;
                (self.on_chunk)(&self.stats);
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.stats.errored = true;
                (self.on_chunk)(&self.stats);
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::Pipe;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn meter_counts_elements() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let log2 = log.clone();

        let result = Pipe::from_iter(vec![1, 2, 3, 4, 5])
            .meter_with("test", move |stats| {
                log2.lock().unwrap().push(stats.clone());
            })
            .collect()
            .await
            .unwrap();

        assert_eq!(result, vec![1, 2, 3, 4, 5]);

        let snapshots = log.lock().unwrap();
        let last = snapshots.last().unwrap();
        assert_eq!(last.elements, 5);
        assert!(last.completed);
        assert!(!last.errored);
        assert_eq!(last.name, "test");
    }

    #[tokio::test]
    async fn meter_reports_errors() {
        use crate::pull::{ChunkFut, PullOperator};

        struct Fail;
        impl PullOperator<i64> for Fail {
            fn next_chunk(&mut self) -> ChunkFut<'_, i64> {
                Box::pin(async { Err("boom".into()) })
            }
        }

        let errored = Arc::new(Mutex::new(false));
        let errored2 = errored.clone();

        let result = Pipe::from_pull_once(Fail)
            .meter_with("fail-stage", move |stats| {
                if stats.errored {
                    *errored2.lock().unwrap() = true;
                }
            })
            .collect()
            .await;

        assert!(result.is_err());
        assert!(*errored.lock().unwrap());
    }
}
