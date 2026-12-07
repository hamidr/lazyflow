# Cookbook

## ETL pipeline

```rust
Pipe::from_iter(raw_records)
    .map(|r| parse_csv(r))
    .and_then(|r| r.ok())              // drop parse failures
    .filter(|r| r.amount > 0.0)
    .chunks_timeout(1000, Duration::from_secs(5))  // micro-batch
    .eval_map(|batch| insert_db(batch))
    .for_each(|count| println!("inserted {count} rows"))
    .await?;
```

## Fan-out / fan-in

```rust
let branches = Pipe::from_iter(events)
    .partition(4, 8, |e| e.user_id as u64);  // hash-partition by user

let results = Pipe::merge(branches
    .into_iter()
    .map(|branch| branch.map(process))
    .collect())
    .collect().await?;
```

## Graceful shutdown

```rust
let token = CancelToken::new();
let pipe = Pipe::iterate(0, |x| x + 1)
    .with_cancel(token.clone())
    .prefetch(4)
    .map(|x| x * 2);

// Later: source stops, pipeline drains buffered elements
token.cancel();
```

## Reusable transforms

```rust
let normalize = Transform::new(|p: Pipe<f64>| p.map(|x| x / 100.0));
let clip = Transform::new(|p: Pipe<f64>| p.map(|x| x.max(0.0).min(1.0)));
let pipeline = normalize.and_then(clip);

let result = Pipe::from_iter(values).apply(&pipeline).collect().await?;
```

## Shared memory budgets

Implement `MemoryBudget` once, wrap it in `Arc<MemoryContext>` with custom
sizers for heap-owning types, and attach it at the outermost point before
running concurrent pipelines. An outer `with_memory_budget` always wins over
inner overrides.

```rust
let ctx = Arc::new(
    MemoryContext::new(arena_budget)
        .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity())
        .with_vec_sizer::<String>()
        .with_pair_sizer::<String, String>(),
);

let result = Pipe::from_iter(records)
    .chunks(64)
    .prefetch(4)
    .with_memory_budget(Arc::clone(&ctx))
    .collect()
    .await;

if let Err(PipeError::MemoryExceeded) = result {
    // All buffered bytes are automatically released on error, cancellation, or drop.
}
```
