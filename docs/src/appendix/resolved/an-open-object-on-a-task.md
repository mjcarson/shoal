# 499. An open object could not be held on a spawned task

## Symptom

A task given to `tokio::spawn` that holds an [`ObjectFile`](code:shoal-client/src/client/objects.rs::ObjectFile) across an `.await` did not compile: *cannot be sent between
threads safely*. So an object could be read as a stream only on the task that drives the runtime, or on a `LocalSet`.

## Cause

`ObjectFile` keeps the read or the write it is waiting for as a boxed future, and both were boxed as `dyn Future` with no
`+ Send`. The futures themselves were `Send`; the box forgot it.

## Evidence

**Reproduced** on the tree before the fix (`eb828554`), by the function below in `shoal-client-check`, written first:

```text
error[E0277]: `dyn std::future::Future<Output = Result<(ObjectInfo, Vec<u8>), Errors>>` cannot be sent between threads safely
    --> shoal-client-check/src/lib.rs:350:83
     |
 350 | pub fn hold_an_open_object(file: shoal::client::ObjectFile<'_, CheckDbClient>) -> impl Send + '_ {
     |                                                                                   ^^^^^^^^^^^^^^
```

Found planning shoalctl's [downloads](../../operations/shoalctl.md#downloading-objects), whose work is all on spawned tasks.

## The fix

Both futures are boxed `+ Send`. `ObjectFile`'s `AsyncRead` and `AsyncWrite` ask of the schema what those futures then need:
`Send + Sync` of it, and `Send` of its query kinds, its response kinds and their archived form. Every schema `#[shoal::db]`
generates has them.

## Alternatives rejected

- **Reading in shoalctl with `read_range`.** It would write again what `ObjectFile` does, and leave the next caller where this
  one was.
- **A `LocalSet` for downloads.** It would put them on the thread that draws the UI.

## Invariants to uphold

- **What `ObjectFile` holds is `Send`.** A field that is not, or a future boxed without saying so, takes it back.

## Still open

Nothing of this item. [Item 500](a-stale-range-of-an-open-object.md) was found by the first download that used it.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cargo check -p shoal-client-check --no-default-features`, its `hold_an_open_object` | It does not compile |

## Related

- [500. A stale range of an open object](a-stale-range-of-an-open-object.md), in the same type.
- [The client's objects](../../api/client.md).
