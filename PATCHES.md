# Boundless client transport patches

The fork is based on the published 4.0.0 crate source
(`dc679c048fdd527def370fc5269af6f357c685c3`). Boundless selects the
release's `raw-string` feature for exact NAME filenames and path inputs.
The release supplies opaque handles and decodes NAME longnames for display.
Retained wire codec patches preserve binary extended attributes, unknown numeric
STATUS, ordered opaque VERSION announcements and packet count validation. As in
upstream 4.0.0, a packet decodes from its fields and bytes after them are
ignored: the SFTP draft states no requirement for their receiver, and
OpenSSH's client reads its fields without checking the remainder. Boundless's
SSH SFTP driver keeps the Session when a reply carries such bytes. The native
packet limit still rejects a length before a payload read. The
`runtime_contract` regressions exercise these facts, including
`replies_with_trailing_bytes_answer_their_fields`.

The current qualification is 43 tests passed at `2c4a0d85` with `raw-string`
(pool run `rt-130fa86135814ab7b59dab8b557b992f`): the library and the
`admission`, `close_submit`, `completion_sink`, `runtime_contract` and
`terminal_errors` targets. Sections that compare with upstream `c2776c64` or
`e8de8f90`, or cite receipts on those bases, are historical unless they also
name 4.0.0.

## Preserve the first transport termination cause

Upstream HEAD `e8de8f903cb019f32beb26cc1195c7c71bef121f` was checked: its reader
and writer still log errors and drop pending senders. The caller can therefore
receive `sender dropped` instead of the actual transport or codec failure.

- Retain typed, shareable I/O errors, including their OS code and source chain.
  Preserve codec and handler errors through both error enums.
- Record the first terminal cause before cancellation wakes the other transport
  half. Notify the handler before pending requests are released. Explicit close
  never replaces an already recorded cause.
- Serialize output admission with terminal publication. Distinguish a full queue
  from an ended transport; `NotSent` wraps the retained cause for refused output.
  Already admitted requests retain an unknown wire outcome. The unused
  task-local `DispatchTracker` and its enqueue probe were removed: neither
  Boundless nor other fork code used them. Queue admission, request ownership
  and per-handle CLOSE accounting remain unchanged.
- Pending requests all receive the first cause; subsequent requests are refused
  with that cause. Rejecting a duplicate request ID does not remove its original
  waiter. Request cancellation still removes only its own pending entry.
- Preserve clean EOF at a frame boundary separately from partial-header/body EOF.
  Shutdown cancels and joins a blocked writer rather than waiting for the peer.

`tests/terminal_errors.rs` exercises read reset with concurrent pending requests,
write failure, codec/truncation errors, subsequent requests, queue full/closed,
blocked shutdown and duplicate initialization. `tests/runtime_contract.rs` retains
wire and lifecycle regressions. No automatic retry, reconnect or replay is added.

## Distinguish invalid peer packets at raw client dispatch

Upstream `dc679c048fdd527def370fc5269af6f357c685c3` reports a wrong-direction
decoded packet or duplicate or unsolicited VERSION as an unexpected behavior.
Its reader logs the failure and remaining Requests can report a dropped
sender. An unexpected type in a correlated request still comes from that
request's own converter. Keep the separate classification and response paths:
a raw invalid peer packet has a typed cause, and the existing raw Driver
first-cause latch stores that cause before notifying Requests. Fatal VERSION
validation leaves the pending request for that fanout. The actual first raw
failure reaches direct Requests and later `NotSent` without copying its event.
The response for an already-cancelled ordinary ID remains ignored. The patch
does not change timeout, retry, cancellation of Requests, channel close or
explicit shutdown. The transport's existing I/O error handling remains the
same. Boundless's `ssh/sftp/native_end.rs` uses the discriminator to report
an invalid peer packet independently of a local submission or an original
correlated response failure.

`tests/terminal_errors.rs::wrong_direction_and_duplicate_version_keep_the_raw_peer_error`
covers the direct and admission-wrapped cause and their shared raw identity.
The existing duplicate-init test keeps the local duplicate request refusal.

## Distinguish malformed correlated extension replies

LIMITS and STATVFS used `decode_extension` while FSTATVFS duplicated its
body decoding. All three now use that entry. FSTATVFS keeps its STATUS arm,
including STATUS OK as a status result. A body codec failure, such as a
short body, carries its original codec source in `CorrelatedProtocol`.
Bytes after the body are ignored, as upstream decodes them. Boundless's
`ssh/sftp/native_end.rs` uses this origin to end the affected Session
without using the reply error as the raw transport's first cause.

Upstream `dc679c04` decodes LIMITS and STATVFS after the original Request
takes its reply. An error returns from that future. Its raw reader ends the
transport on a frame or packet decode failure before request correlation.
The fork keeps both error paths at their original owners and keeps the fork's
completion sink. The correlated check adds no retry, cancel, timeout, or
close action to the fork. In upstream and the fork a cancelled or expired
request leaves its existing disposal to its Request and reader, and native
termination keeps its own close and shutdown behavior. The raw fork still
latches the first cause and preserves it through direct fanout and `NotSent`.

`tests/terminal_errors.rs::fstatvfs_uses_the_correlated_extension_decoder_and_keeps_status`
checks the marker and codec source for short LIMITS, STATVFS and FSTATVFS
bodies, the open raw session, and the original FSTATVFS STATUS arm.
`runtime_contract::replies_with_trailing_bytes_answer_their_fields` checks
that a LIMITS body with a trailing byte answers its four fields.
`malformed_and_truncated_responses_retain_the_driver_reason` checks the
separate direct and wrapped raw origin.

## CLOSE ownership (2026-10-02)

Adapt upstream 9ec98bd0920b9b4eceeee3f3ed6e18b479b2d417: retire an open handle
after synchronous CLOSE queue admission, rather than waiting for STATUS OK.
Refused admission preserves ownership. A lost/error reply does not authorize
reuse or retry of that handle. Track the actual opaque byte handles so repeated
CLOSE cannot decrement a sibling's count; unknown/closed handles are refused
locally. File shutdown marks an admitted close once, even if its waiter is
cancelled. Preserve bounded framing, request IDs and joined transport shutdown.

`cargo test` passes on macOS arm64, including queue refusal, cancelled waiter,
error reply and duplicate-close accounting plus terminal/codec regressions.

After removing the unused tracker, `cargo +1.97.0 test --lib close`
(3 tests) and `cargo +1.97.0 test --test runtime_contract --test terminal_errors`
(9 tests) pass on macOS arm64.

## Expose synchronous CLOSE submission (#63, batch 2)

`RawSftpSession::close_submit(&self, handle: Vec<u8>) -> SftpResult<Request>`
exposes the existing single CLOSE admission checkpoint. The public `Request`
future owns the pending ACK and returns `SftpResult<Packet>`; STATUS packets
must be inspected for success or failure. `close` and file shutdown use the
same checkpoint. Refused admission preserves the handle; admitted CLOSE retires
it synchronously, regardless of cancelled observation or a failed STATUS. No
retry is introduced. The existing upstream CLOSE path and Tokio's synchronous
`mpsc::Sender::try_send` admission were inspected.

Regression: `cargo test --locked --test close_submit --lib close` passes
(4 tests, exit 0) on macOS arm64. On the unchanged fork the public regression
fails to compile because `Request` is private and `close_submit` absent (exit
101). The peer holds back STATUS until the retained request is observed pending,
then sends a failure; a sibling handle still completes FSTAT. Unit regressions
cover full-queue refusal, cancelled observation and failed STATUS accounting.
`cargo test --locked --test runtime_contract --test terminal_errors` also passes
(9 tests, exit 0).

## Expose synchronous READ submission (Boundless #68)

`Submit::read(self, handle: &[u8], offset: u64, len: u32)
-> SftpResult<ReadRequest>` (from `RawSftpSession::submit`) admits one READ
under the same handle lock
`close_submit` takes: a handle that is not open, or whose CLOSE was admitted,
sends nothing (`UnexpectedBehavior`), so CLOSE and READ admission of one handle
are ordered. The public `ReadRequest` future owns the pending reply and checks
it as `read` does, through one shared function: DATA of at most `len` bytes,
`UnexpectedPacket` for more, and a STATUS as `Error::Status`. A refused
admission (full queue, read limit) leaves no pending request. Dropping the
future cancels only reply observation; no retry is introduced.

Boundless reads an SFTP file as a body fed one READ at a time: it reserves
room, submits the READ in a short critical section beside its own handle
table, and awaits the reply outside it, so other requests run while a read
waits and a CLOSE it admits stops further READs. Upstream's crate-private
`read_nowait`, used by `File`, is the admission this wraps.

Regression: `cargo +1.97.0 test` passes on macOS arm64 (lib 8, including
`read_is_admitted_only_for_a_handle_held_open`,
`refused_read_admission_leaves_no_pending_request` and
`a_submitted_read_checks_its_reply_as_read_does`; the integration tests 1, 4
and 5), and `cargo +1.97.0 clippy --all-targets` reports nothing. On the
unchanged fork the regressions do not compile: the READ submission and
`ReadRequest` are absent. The `RawSftpSession::read_submit` shorthand for
`submit(None).read` was later removed, since Boundless never called it; its
regressions drive `Submit::read`.

## Expose the stream's end between packets (Boundless #68)

`client::error::Error::is_stream_end(&self) -> bool` says whether the reader
met the server's stream ending where its next packet would begin: `read_packet`
reads no byte of a length header, which only that produces
(`error::Error::UnexpectedEof`, carried as `Error::Protocol`). The crate-level
error is private, so a caller could not tell that end from a malformed packet,
which also arrives as `Protocol`. A stream ending inside a packet stays an I/O
error, and a later refused request stays `NotSent`; neither is a stream end.

Boundless reports such an end as the subsystem's: its connection's published
end, else `protocol_closed` by the peer, not a malformed reply. OpenSSH's
`sftp-client.c` and node ssh2's `SFTP.js` also keep the input's end apart from
a packet they cannot parse.

Regression: `tests/terminal_errors.rs`
`a_stream_ended_between_packets_is_its_end` (the end, and a later request's
`NotSent` that is not one) and `malformed_and_truncated_responses_retain_the_driver_reason`
(neither a malformed nor a truncated reply is a stream end). On the unchanged
fork they do not compile: `is_stream_end` is absent. `cargo +1.97.0 test`
passes on macOS arm64 (lib 8; the integration tests 1, 4 and 6), and
`cargo +1.97.0 clippy --all-targets` reports nothing.

## Restore graceful drain and high-level write backpressure (F5/F6)

Start from upstream c2776c64 `src/client/rawsession.rs:278-284` and
`src/client/mod.rs:119-139`: close/Drop queues an empty sentinel after accepted
writes, the writer drains them, calls shutdown, then stops the reader. Restore
that order. The necessary bounded-queue difference is closing its receiver
through a close signal instead of try-sending a sentinel into a possibly full
queue. After that signal, the writer drains actual enqueued packets with
`try_recv`: an empty queue finishes the drain even if an unspent `Admission`
still holds capacity. Tokio's `recv` otherwise waits for outstanding permits
after receiver closure. The terminal-locked admission checkpoint guarantees
no later enqueue can succeed. No packet is admitted after close. Explicit
`shutdown` retains the
recorded Boundless abort-and-join behavior for a blocked transport; Drop and
close_session regain upstream graceful behavior. First-error retention stays.

Upstream File::poll_write never encounters transient full admission because
its output queue is unbounded. Keep its packet/ack accounting and the fork's
required bounded queue; use the shared owned admission reservation before allocating
or dispatching the File WRITE. Ready permits enter the same terminal-locked
admission checkpoint as ordinary requests. Raw synchronous requests retain
explicit Limited refusal. Only the existing queue reservation is retained across a pending poll; no
request ID or packet is created until capacity is ready.

Regressions: `graceful_close_drains_a_full_queue_and_shuts_down_the_writer`
checks all accepted bytes followed by EOF even when close starts at full capacity;
`graceful_close_drains_accepted_output_while_an_unspent_admission_is_held`
keeps an admission through EOF on the real `close_session` path, checks exactly
one accepted STAT, and then checks terminal refusal when spending that admission;
`a_file_write_waits_for_a_full_output_queue_then_sends_once` checks Pending,
then the single exact WRITE and byte position. The existing
`full_and_closed_output_are_distinct_and_blocked_write_can_join` continues to
check immediate bounded abort.

On macOS arm64 with consumer Rust 1.97.0: `cargo test --lib --tests`,
`cargo clippy --lib --tests -- -D warnings` and `cargo fmt --all --check` pass.

## Retain File terminal refusal while awaiting output capacity (review A R2)

Start from upstream c2776c64 `client/fs/file.rs:401-415`: File reports the
raw submission error and advances position only after submission. The fork's
necessary difference is waiting for its bounded queue, instead of upstream's
unbounded enqueue. That wait must preserve the existing Driver terminal
owner's first cause and refusal, rather than inventing a BrokenPipe or waiting
for capacity after close. After rebasing W4c onto ea996e85, File polls the
same `RawSftpSession::admission()` future as other waiting submitters. That
future selects the driver's existing close signal against `reserve_owned`,
prefers the published terminal cause when both are ready, and checks the
retained cause after reservation. `Driver::send_in` serializes every final
admission with termination. A refused or abandoned reservation returns its
room. This replaces the File-only WriteSender/send_reserved path; no second
capacity or terminal owner and no replay remain.

File regressions drive a genuinely full queue on the current-thread runtime,
then explicit close, checking its wake, typed NotSent(Closed), and unchanged
position; a real AsyncRead reset followed by receiver/driver termination must
remain the typed/source cause of the next File write. Both fail on 97a44eb8
(missing close wake and generic BrokenPipe respectively). The existing
capacity-to-WRITE regression continues to assert one packet and one position
advance. F5's drain-before-shutdown contract and explicit abort/join remain;
the held-admission drain correction is documented below.

On macOS arm64 with consumer Rust 1.97.0, `cargo test --lib --tests`, strict
lib/tests Clippy and workspace fmt pass (exit 0), including both regressions
and the existing capacity/packet-position and graceful-drain tests.

## Admission into the pending output queue (W4c)

Plan v23 W4c and W11f: the fork's 32-packet pending output queue
at `ea996e85` is reachable. Raw `Driver::send` only tries it synchronously
under the terminal lock, refusing a full queue with `Error::Limited`; that
base already waits for File WRITE capacity under the retained terminal owner.
Current upstream HEAD `2ef937985fa965a3e1a8a83828ce7acab30719d6` was fetched and
compared: `client/mod.rs::run_with_config` still uses an unbounded queue and
`rawsession.rs` sends every request into it. It offers no owned bounded
admission or per-request completion sink. Boundless submits under its own session lock,
which a CLOSE must not leave between native admission and its handle table's
removal, so it cannot wait for room there: a waiter holding that lock would
block every request that already holds room and waits for the lock.

`Driver::admission()` and `RawSftpSession::admission()` return a future that
borrows nothing and resolves to an `Admission`: room for one packet, reserved
through Tokio's `Sender::reserve_owned` (1.54.1 `sync/mpsc/bounded.rs`).
The existing close signal wakes it even when a full queue cannot drain;
close/reset answers it with `Error::NotSent` carrying the first terminal cause,
including after the receiver ends. Dropping an
unspent `Admission` returns its room. `Driver::send_admitted(admission, bytes)`
spends it under the same terminal lock as `send`: the transport's end still
refuses it, a full queue never does, and an admission from another session is
refused (`UnexpectedBehavior`). This is the readiness/call split of tower's
`Buffer` (0.5.3 `buffer/service.rs:97-128`), where readiness reserves a channel
slot that the call then spends.

`RawSftpSession::submit(Option<Admission>) -> Submit` submits one request
synchronously. Each `Submit` method sends what the `RawSftpSession` method of
the same name sends, with the same local checks, and returns a `Request<T>`
that answers what that method returns (`Request` is `Request<Packet>` by
default; `ReadRequest` is `Request<Data>`). `Submit::close` and `Submit::read`
admit as `close_submit` does, under the handle lock. Without an
admission a full queue still refuses with `Error::Limited`; a refused request
sends nothing, leaves no pending reply and returns its admission's room. The
asynchronous methods, `close_submit`, and `File` delegate to the
same final admission checkpoint. File polls this same admission future before
creating a request ID or WRITE packet, retaining upstream packet/ACK and
position accounting and ea996e85's terminal refusal. Synchronous raw methods
still refuse full capacity immediately. Graceful close drains accepted
output independently of admissions still held by callers, and explicit
shutdown still aborts and joins blocked transport tasks.
Cancelling a capacity wait or dropping an unspent admission sends no packet;
no retry, timeout policy, extra queue or semaphore is added.

Regression: `rawsession::admission_tests`
(`an_admission_waits_for_room_and_its_request_is_never_refused_for_room`,
`the_sessions_end_answers_a_waiting_admission`,
`a_refused_admitted_request_returns_its_room`,
`a_reserved_request_is_refused_after_close_without_losing_its_handle`,
`dropping_an_unspent_admission_returns_room_without_sending`) and `tests/admission.rs`
(`requests_submitted_in_reserved_room_answer_what_their_methods_return`: init,
open, a READ of the opened handle, a STATUS error and CLOSE, each in reserved
room). At the pre-W4c base ea996e85, `admission`, `Admission` and `submit`
are absent. The File regressions inherited from ea996e85 still drive a full
queue becoming one exact WRITE, close waking and refusing a full-queue write
without advancing its position, and the first typed reset surviving receiver
termination. Restoring 9f913bc's capacity-only admission body in the rebased
File path makes the close-wake regression fail (exit 101); restoring the shared
terminal-aware future passes it. This demonstrates why reusing the original
W4c future unchanged would lose the new base's behavior.

## Per-request completion sinks and late HANDLE ownership (W4c)

Plan v23 W4c and Rule 7: an answer completed after its waiter left must reach
its owner's disposition, never vanish, and an OPEN whose HANDLE arrives after
its waiter left must stay closable so the abandoned open gets CLOSE. Current
upstream `2ef937985fa965a3e1a8a83828ce7acab30719d6` was fetched and compared:
`rawsession.rs::Request::drop` removes the pending sender, `SessionInner::reply`
ignores a failed send to a dropped receiver, and `open`/`opendir` count a handle
only after the waiter's own await. The rebased fork base `ea996e85` retains
those three result-loss paths: a reply handed over but not yet polled is dropped
with its receiver, a later reply is ignored, and a late HANDLE never enters the
handle set, so `close_submit` refuses it and the server keeps it open.

`client::CompletionSink<T>` (`CompletionSink::new(Fn(T) + Send + Sync)`) is
installed per request with `Request::with_sink(CompletionSink<SftpResult<T>>)`
before awaiting, on any `Request<T>` that `submit` or `close_submit`
returns. It receives what the request would have answered,
exactly once: an answer sent after the waiter was dropped or timed out, an
answer sent but not yet polled when the waiter was dropped (the dropping waiter
closes then takes), or the session's end while it was pending. An answer the
waiter takes never reaches it; a timed-out waiter with a sink still takes an
answer already handed over. A request with a sink stays pending after its waiter
leaves; without one, dropping it removes the pending reply as before. The sink
runs synchronously, on the reader task or the task dropping the waiter, outside
the session's locks, and must not block or panic.

An answer its waiter takes is outside the sink's custody. An adapter must
retain a successful OPEN/OPENDIR HANDLE until its own resource publication
succeeds. If publication refuses (including W17 memory or identity admission),
the same retained completion/disposal owner must CLOSE it through the existing
admission checkpoint and retain the ACK. Installing a sink alone cannot dispose
of a taken but unpublished HANDLE; no second fork owner or sink API is needed.

The reply's conversion, including an OPEN's registration of its HANDLE in the
session's handle set, now runs where the answer is taken: on the waiter's poll,
or before the sink is called. A late HANDLE therefore reaches the sink held
open, and its owner closes it through `close_submit` or `Submit::close`. A late
HANDLE whose request has no sink is still ignored and never registered. The
private `Pending` reply hands every answer over through one `complete`
checkpoint, which gives an answer whose receiver closed to the sink; dropping
it unanswered completes it with the session's end, which the waiter reads as
the transport's recorded cause, as before. Ending the session completes the
pending replies after removing them from the request map, so no sink runs under
its locks. This follows Tokio's oneshot close-then-take idiom (1.54.1
`sync/oneshot.rs` `Receiver::close`, `try_recv`) and the shape of russh's
`CompletionSink<T>` (W4b) and ldap3's `RawDispatch::with_late_write_sink` (W4f).

Regression: `tests/completion_sink.rs`
`answers_a_waiter_left_reach_its_sink_once_on_both_sides_of_the_handoff` (sent
after the waiter left, sent but not polled, taken, and after a timeout; each
reaches the sink once or, when taken, never), and
`a_late_handle_reaches_its_sink_held_open_so_its_owner_can_close_it` (the late
HANDLE is closed with `close_submit` and the peer receives its CLOSE; a late
HANDLE without a sink is not registered), and
`the_sessions_end_reaches_the_sink_of_a_request_its_waiter_left`. With the
disposition disabled (`dispose` a no-op) all three fail (exit 101). On the
unchanged fork they do not compile: `CompletionSink` and `with_sink` are absent.


## Rebased W4c verification (2026-10-29)

W4c is rebased onto ea996e85 (including 97a44eb's graceful drain and File
backpressure, and ea996e85's retained terminal ownership). On macOS arm64 with
Rust 1.97.0 and a locally generated, uncommitted Cargo lockfile (Tokio 1.54.1):

- `cargo +1.97.0 test --locked --lib admission_tests`: 11 passed, exit 0,
  covering the five admission tests and six existing CLOSE/READ admission tests.
- `cargo +1.97.0 test --locked --lib write_capacity_tests`: 3 passed, exit 0.
- `cargo +1.97.0 test --locked --test admission --test completion_sink
  --test close_submit --test terminal_errors --test runtime_contract`: 17
  passed (1 + 3 + 1 + 7 + 5), exit 0.
- After restoring the negative controls, `cargo +1.97.0 test --locked --lib
  client::`: 14 passed, exit 0, and `cargo +1.97.0 test --locked --test
  completion_sink`: 3 passed, exit 0.
- `cargo +1.97.0 clippy --all-targets --locked -- -D warnings`: exit 0.
- `cargo +1.97.0 fmt --all --check`: exit 0.

Each command ran through the machine's build-slot wrapper, using this
worktree's target. The task-local build environment disables the configured
sccache wrapper after it refused incremental compilation; no shared build
configuration changed. The initial missing-lockfile refusal was resolved by
`cargo +1.97.0 generate-lockfile` (exit 0).

Negative controls on the rebased source: restoring the old W4c capacity-only
admission makes the File close-wake test fail (exit 101); disabling `dispose`
makes all three completion-sink tests fail (exit 101), including the peer's
late-HANDLE CLOSE effect. Both mutations were restored byte-for-byte before
final verification. Boundless integration and its pin are separate: existing
raw APIs remain available, but the adapter must explicitly use the admission
future and install per-request dispositions to gain W11f waiting and W4c late
completion ownership.

## Finish graceful drain despite held admissions (W4c review R1)

At `b774ee71`, a caller could keep an unspent `Admission` alive while calling
`RawSftpSession::close_session`. The writer closed its queue and awaited
`recv()`, which Tokio 1.54.1 deliberately keeps pending until outstanding
permits are released, even after all queued packets are gone. The peer could
receive accepted bytes but never EOF. This was a regression of the rebase's
graceful-close preservation claim.

Upstream `2ef937985fa965a3e1a8a83828ce7acab30719d6` queues an empty close sentinel
after accepted packets and shuts down without waiting for other live sender
clones. Keep that drain-before-shutdown effect. In the existing fork writer,
once the close signal is observed, use `try_recv` to drain actual packets and
finish at queue emptiness. This is sound because `Driver::close` and transport
termination publish through the same terminal lock that `Driver::send_in`
holds through enqueue: no later packet can enter, including through a held
permit. The writer remains the sole drain owner; no permit census, extra queue,
semaphore, timeout or retry is added. Explicit shutdown retains abort-and-join.

The real `close_session` regression
`graceful_close_drains_accepted_output_while_an_unspent_admission_is_held`
keeps its admission alive through peer EOF, verifies one exact accepted STAT,
then checks `NotSent(Closed)` when spending that admission and completion of
the accepted request with the retained terminal cause. The peer keeps its
write half open. On `b774ee71` with only the new test added, one executed test
fails awaiting EOF (exit 101); with the drain fix, it passes. The existing
full-queue drain and explicit abort/join tests remain.

On macOS arm64/Rust 1.97.0, through build-slot with `CARGO_INCREMENTAL` unset:

- `cargo +1.97.0 test --locked --test terminal_errors graceful_close`: two
  passed, exit 0 (the held-admission case and the original full queue).
- `cargo +1.97.0 test --locked --test terminal_errors
  full_and_closed_output_are_distinct_and_blocked_write_can_join`: one passed,
  exit 0.
- `cargo +1.97.0 test --locked --lib write_capacity_tests`: three passed, exit 0.
- `cargo +1.97.0 clippy --all-targets --locked -- -D warnings`: exit 0.
- `cargo +1.97.0 fmt --all --check`: exit 0.

The adapter checklist also now retains custody of taken-but-unpublished HANDLEs
through bounded CLOSE/ACK disposal. Its actual implementation and a peer test
of publication refusal remain part of the authorized post-W17 adapter change;
Boundless source and its pin are unchanged here.

### Bound native request and handle populations and outgoing encoding

An ordinary reply place follows its packet from registration through the unread reply or completion sink. The independent writer queue continues to gate output. A handle place covers OPEN through CLOSE, whose reply has its own capacity. Upstream checks confirmed handles against the negotiated maximum and has no independent room for handed-over replies. `reply_room_follows_the_unread_envelope` and `a_closing_handle_owns_room_outside_the_ordinary_reply_count` cover the lifetime and separate close progress. The serializer checks both frame length bases before growth, including extension data and borrowed writes.
The callback branch keeps the native place while the original synchronous
sink consumes its packet, as the unread reply branch keeps it through take.

### Report the effective outbound client packet maximum

Boundless needs the actual framed-byte cap to explain why an unsent SFTP
request was refused and how a caller can shorten it. The bounded client
encoder returns `PacketTooLarge { maximum }` before exceeding the smaller
of its declared cap plus the four-byte prefix and any positive negotiated
packet cap. Plain payload and server serialization keep their default errors.

Upstream 4.0.0 (`dc679c04`) `RawSftpSession::send_bytes`
(`src/client/rawsession.rs:293-301`) checks the already encoded packet's total
byte length before registering a pending request or enqueuing the bytes, and
returns `Limited(String)`. It did the same at `c2776c64c27e554dda0e0304925f890833fea5b1`.
The fork's existing incremental encoder still refuses before allocating
beyond the cap. In both cases the refused request spends no queue slot and
sends no bytes. This patch changes only the error at that size check. It
adds no retry and leaves the fork's existing cancellation, timeout, close,
pending-request and permit-release paths as they were. A refused CLOSE still
keeps the native handle because its packet is encoded before native admission.

`client_frame_limit_reports_the_applied_total` covers the local and peer caps,
the exact framed boundary and extension prefix.
`an_oversize_packet_never_registers_and_leaves_room_for_a_fitting_request`
checks an oversize OPENDIR followed by the first real request, a fitting STAT.
On 4.0.0 both tests passed in the 43-test run above. Historical, on the
earlier base: the serializer and raw-session regressions passed in Pool on
Windows (`rt-77be3d69edc04d30b85d4b735957bffb`, 16 passed).

## First terminal recipient

Boundless `src/protocols/ssh/sftp.rs` and `ssh/sftp/native_end.rs` need the
first transport cause during initialization and before the pending request
sweep, even with no IDs. Upstream 4.0.0 has no such recipient. The optional
raw constructor binds it before either half starts. Terminal installation
deposits once under admission exclusion and wakes the publisher after unlock.
The same cause still reaches refused sends and pending requests. Local close
still drains accepted packets. Shutdown still cancels and joins both halves.
Reader, write and shutdown failures keep their first cause. Request timeouts,
cancellation and retry behavior are unchanged.

The `terminal_recipient` cases in `tests/terminal_errors.rs` cover an idle
parser failure, writer failure during INIT, explicit close and Drop.

## Apply LIMITS at reply correlation

The raw submission API added here can deliver a buffered reply on Request
drop after a later reply has reached its sink. Submit::limits_with registers
a success observer before enqueue. SessionInner::reply publishes the four
decoded limits in match order before handoff, so later admission can use the
current packet, read, write and handle caps even after caller departure.
It publishes the same complete reply the answer decodes: the first four
uint64 fields, copied without the bytes after them. A short or refused reply
publishes nothing. Boundless's `ssh/sftp.rs` `limits_with` caller installs
limits only through this observer. This extends the local admission API.
Retire it when the client offers equivalent ordered publication. The
regression is admission_tests::limits_publish_in_match_order_before_sink_delivery,
which includes a reply with a trailing byte and a short reply.

### Evidence for shutdown during a partial write

Boundless SSH SFTP teardown relies on shutdown joining the transport even
when the stream cannot take another byte. The runtime_contract INIT and
terminal_errors queue tests now wait for the second write poll to block
after a partial write. They check Closed, full queue Limited, joined shutdown
and subsequent NotSent. This changes only fork tests.

Upstream 4.0.0 describes STATUS OK as success even for READ. Boundless
distinguishes a DATA reply from every peer status in its SFTP read path.
The RawSftpSession documentation follows that existing behavior. The
scripted peer in `replies_with_trailing_bytes_answer_their_fields` contrasts
REMOVE and READ receiving OK. Retire this wording when the upstream
[documentation correction](https://github.com/AspectUnk/russh-sftp/pull/120)
(open) ships. No wire or error behavior changed.

## Attribute flags at reply boundaries

Upstream 4.0.0 truncates undefined flag bits everywhere. In a NAME with
another file to follow, bytes for an unknown field can look like that file's
name and attributes. Keep the codec error there so Boundless SSH SFTP
directory reads cannot return a fabricated entry. Reassess on the next
upstream codec update. The counted wire sequence identifies the last file.
For that file and standalone ATTRS, retain upstream truncation and ignore
the remainder like other reply tails. Missing declared fields still fail.
No transport, deadline, cancellation or retry path changes.

The scripted runtime_contract cases unknown_before_next_name,
unknown_in_final_name, unknown_in_attrs and known_two_names cover the
positions and control. malformed_attributes_and_counts_are_rejected also
checks missing SIZE with an undefined bit.

Boundless charges retained directory entries by capacity. The NAME visitor
preserves the former Serde Vec<File> initial capacity (count capped at
1 MiB of slots) and subsequent push growth. Before reserving, require room
for at least two string lengths and one attribute flag word per file.
The generic sequence check allowed one byte per item. Malformed counts now
fail before reading entries, with the same codec error path. The NAME tests
one_name_retains_one_file_slot and impossible_name_count_fails_before_decoding_entries
cover the retained capacity and early refusal.

## Restore 4.0.0 high-level behavior

Boundless #3231. Use dc679c0 for file types, metadata, seek reset and
SftpSession, including upstream tests for opaque handles, directory order
and cleanup, write truncation, short reads and POSIX rename. The high-level
client adapts opaque handles to the admission API's Vec, submits the same
best-effort CLOSE after a failed READDIR, uses Version::supports on ordered
extensions and converts both rename paths before submission. File's two
admission fixtures set the restored feature to false. Boundless uses the
raw client, not a separate high-level policy. No upstream fix is pending.
