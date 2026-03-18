# Simplification Review

I went through `src/main.rs`, `src/config.rs`, and `src/offsets.rs`. The code is already pretty disciplined; the best simplifications are mostly about removing repeated control flow and a couple of hot-path allocations.

- `src/offsets.rs:66` - `OffsetStore::set` does `mapping_id.to_string()` on every ack. You can `get_mut` first and only allocate when a mapping is first created. That simplifies the hot path and should be slightly faster, not slower.
- `src/main.rs:287` - each relayed message clones the full `TopicMapping` into `relay_message`. Passing a smaller precomputed context like `Arc<{ mapping_id, destination_topic }>` makes ownership simpler and reduces per-message cloning.
- `src/config.rs:172` and `src/config.rs:178` - `mapping_id()` and `sanitized_mapping_id()` rebuild strings repeatedly. Precomputing those once during config load/validation would simplify a lot of call sites and remove repeated allocation/sanitization work.
- `src/config.rs:183` - `InitialOffset::describe()` can become a `Display` impl. Then logs can use `%mapping.initial_offset` directly, which is simpler and avoids building temporary `String`s.
- `src/main.rs:215`, `src/main.rs:257`, `src/main.rs:343`, `src/main.rs:370` - shutdown handling is duplicated across several `tokio::select!` blocks. Extracting a small helper for the watch-channel shutdown checks would make this much easier to read and audit with no runtime downside.
- `src/main.rs:460`, `src/main.rs:502`, `src/main.rs:534` - Kafka client setup repeats the same config-building pattern. A shared helper to apply endpoint/common properties would reduce boilerplate and drift risk while staying performance-neutral.

## Smaller opportunities

- `src/main.rs:185` - add a type alias for `BoxFuture<'static, Result<DeliveryOutcome>>`; it would shorten several signatures without changing behavior.
- `src/config.rs:210` - `sanitize_identifier()` currently does a second scan with `trim_matches('-').is_empty()`. You can track whether any non-dash char was produced during the first pass and skip that extra walk.

## Notes

- I did not see any obvious algorithm-level simplifications that keep the same backpressure, ordering, and shutdown semantics; most of the remaining complexity looks earned by the delivery guarantees.
- I also tried to run `clippy`, but `cargo` is not installed in this environment, so this review is from source inspection only.
