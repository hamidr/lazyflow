# Connectors

Each connector is a separate crate so the core stays small.

| Crate | Provides |
|-------|----------|
| `lazyflow-io` | File, TCP, UDP constructors |
| `lazyflow-http` | SSE source, WebSocket source/sink |
| `lazyflow-grpc` | gRPC streaming source, server response adapter |

## TCP echo server (`lazyflow-io`)

```rust
use lazyflow_io::net;

net::tcp_server("0.0.0.0:8080".parse()?)
    .map(|conn| {
        let (lines, writer) = conn.into_lines();
        lines.eval_map(move |line| {
            let writer = writer.clone();
            async move {
                writer.write_all(format!("echo: {line}\n").as_bytes()).await?;
                Ok(line)
            }
        })
    })
    .par_join_unbounded()
    .for_each(|line| println!("{line}"))
    .await?;
```

A runnable version is in [`examples/tcp_server.rs`](https://github.com/hamidr/lazyflow/blob/main/examples/tcp_server.rs).

## Server-sent events (`lazyflow-http`)

```rust
use lazyflow_http::sse;

sse::connect("https://example.com/events")
    .filter(|e| e.event.as_deref() == Some("update"))
    .map(|e| e.data)
    .for_each(|data| println!("{data}"))
    .await?;
```

- Parses incrementally across HTTP body chunks.
- Auto-reconnects with exponential backoff and `Last-Event-ID` resume, kept
  across id-only frames and reconnects.
- `SseConfig::max_event_size` (default 16 MiB) bounds one event; exceeding it
  ends the pipe with an error and no reconnect.

## WebSocket (`lazyflow-http`)

```rust
use lazyflow_http::ws;

let (incoming, sender) = ws::connect("wss://example.com/ws");

// Send from any task
let s = sender.clone();
tokio::spawn(async move { s.send_text("hello").await });

// Process incoming
incoming
    .and_then(|m| m.text())
    .for_each(|text| println!("{text}"))
    .await?;
```

- Lazy connection, cloneable sender, automatic ping/pong, 16 MiB message limit.
- The socket lives as long as the incoming pipe: once that pipe ends or is
  dropped, the socket closes and `WsSender` sends fail with `PipeError::Closed`.

## gRPC streaming (`lazyflow-grpc`)

```rust
use lazyflow_grpc::streaming;

let response = client.server_stream(Request::new(req)).await?;
let events: Pipe<MyResponse> = streaming::from_tonic(response.into_inner());

events
    .filter(|e| e.is_active())
    .map(|e| transform(e))
    .for_each(|e| println!("{e:?}"))
    .await?;
```

Single-use source with no auto-reconnect: use `retry()` for application-level
reconnection.
