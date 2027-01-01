# Relaytor technical guide

## Responsibilities and source layout

| Component | Responsibility |
| --- | --- |
| Bettor | Work identity, peer discovery, onion circuit construction, one-use receive capabilities, record validation, DHT transport |
| Relaytor | Contact keys, encrypted notices/descriptors, contact TLS, session ordering, acknowledgements, standby paths, recovery |
| Routor | Contacts UI, chat input, display, text framing |

`src/relaytor/api.go` defines application types. `client_api.go` implements invitation and call operations. `identity.go` manages contact keys. `circuits.go` and `socket_transport.go` adapt Bettor primitives. `route_manager.go` maintains routes through a small primitive interface. `session_stream.go` owns the application stream and ordering; `session_path.go` owns per-path framing and liveness. `src/internal/protocol/` contains authenticated invitation records and contact TLS. These are packages within one Go module, so users install one dependency.

## Prepared routes and capabilities

Each endpoint builds three receive circuits before exposing the session. A circuit's terminal relay reserves a random, one-use capability. Relaytor encrypts and signs a descriptor containing that entry relay's ticket and capability, then publishes it through a separate Bettor circuit. The DHT never receives the endpoint's path or IP in that descriptor.

For each lane, the peer looks up the encrypted descriptor through Bettor, constructs an outgoing circuit to its entry relay, and presents the capability. The relay forwards the attachment through the existing receive chain. The connected stream traverses both chains. Both endpoints do this in the opposite direction as well, producing three sending and three receiving paths per endpoint.

Lane mailboxes and TLS session bindings are derived from the private invitation, recipient, and lane number. Every path authenticates both contact keys using TLS 1.3. Endpoint TLS runs in Relaytor before bytes enter the local Bettor API.

The initial inbox notice is encrypted for the intended contact and expires after two minutes. An inbox supports one pending notice; newer notices replace older ones. Route records also expire after two minutes. Replacements receive fresh capabilities. Reusing a consumed capability is rejected. Use a fresh invitation per conversation; simultaneous reuse of an invitation is unsupported.

## Stream and recovery semantics

`Call`, `Listen`, and `Accept` wait for three authenticated paths in each direction, with a three-minute setup timeout. One outgoing path carries application data while the other two are ready as standbys. A failure switches traffic to a surviving path; background route managers prepare, publish, and connect replacements.

Frames are bounded to 16 KiB. The sender retains a bounded window of unacknowledged frames, retries after path failure or missing acknowledgements, and refills available window slots after each advancing cumulative acknowledgement. The default window is 16 frames (256 KiB); applications can select 1–64. The recipient suppresses duplicates across all paths and queues data in order. Its queue is bounded to 64 frames, so a slow reader causes backpressure. A successful `Write` confirms receipt into the remote session queue, not that the remote application has processed the bytes.

Paths exchange heartbeat frames every three seconds and use bounded I/O deadlines. Complete path loss can recover by publishing and finding fresh descriptors while the same Session remains open. If either direction remains unavailable for 90 seconds, the session fails. `PathStatus` reports current incoming/outgoing counts. Replenishment is a target, not a guarantee when the network lacks healthy relays.

`Session` implements `Read`, `Write`, `Close`, `LocalAddr`, `RemoteAddr`, and deadline methods. Read and write may run concurrently. A write deadline failure terminates the logical session because delivery of its pending frame is uncertain; establish a new session rather than silently skipping data. Read deadlines can be reset without closing the session. Application addresses are contact IDs, not peer IP addresses.

Call `Close` for a graceful shutdown before cancelling its context. Close sends a control message and waits up to one second for acknowledgement. Context cancellation promptly aborts local work. If every route is already broken, graceful close cannot reach the peer; its recovery timeout eventually ends the call. Without StatePath, process restarts lose session state and require a fresh conversation. Opt-in checkpoint recovery is described below.

## Identity and configuration

The default socket is typically `~/.local/share/bettor/control/circuits.sock`; pass the expanded absolute path to `NewClient`. The library loads or creates `relaytor.seed` in the node data directory. For a nonstandard socket outside a `control` folder, the seed defaults to the socket's directory. Existing seeds preserve existing contact IDs. Set `Client.IdentityPath` to use a separate file.

New seeds use owner-only permissions and atomic creation. Keep the seed private. The process using Relaytor must have permission to access both its seed and the Bettor Unix socket. Bettor itself no longer needs the contact key.

The library requires Bettor primitive API version 3. Older contact-level APIs are rejected; update Bettor, Relaytor, and Routor together. The local `connected` event refers only to a circuit; Relaytor authenticates the contact before returning a Session to an application.

## Tests

```sh
./scripts/test.sh
```

Tests are stored under `tests/testdata/`. The test script maps them into their Go packages with a temporary overlay. Run the script for the full suite; plain `go test ./...` does not include those files. Unit tests cover arbitrary bytes, deadlines, cancellation, contact authentication, encrypted records, and lost acknowledgements with duplicate suppression. The cross-project test uses real Kademlia over simulated libp2p links:

```sh
cd ../bettor
BETTOR_TEST_RELAYTOR_DIR=../Relaytor ./scripts/test.sh -run TestRelaytorLibraryPreparedRoutesAndRecovery
```

It forces partial and simultaneous complete path loss, verifies continued ordered traffic in both directions, checks that three paths return in each direction, and rejects capability reuse. This tests circuit failures; it does not prove resilience against every pattern of relay loss.

## Privacy and limitations

Endpoints communicate by contact ID without exchanging endpoint IP addresses. Each entry relay still sees its direct client's network address, attachment relays observe joined circuits, and observers may correlate traffic. Stable inbox keys reveal the recipient ID to directory relays. Multiple circuits may share relays; route redundancy does not establish relay independence or defeat traffic analysis. This experimental implementation has not received an independent security audit.

The API is a live byte stream. Offline mailboxes, multi-device identity sharing, and application message histories are outside its scope. Stream checkpoints are opt-in and do not restore application state.

## Current behavior and next work

Read deadlines apply even when received bytes are buffered; resetting the deadline permits subsequent reads. Frame acknowledgements describe delivery to the remote session queue, not application processing.

Session state notifications and configurable recovery policy are implemented. The bounded send window refills continuously as acknowledgements advance, with per-path RTT estimates and bounded retransmission backoff. Durable session resumption is now available through opt-in checkpoints. Offline message queues belong in applications or a separate service above this live-stream library.

For release verification, exercise interrupted writes, slow readers, all-path loss, Bettor restarts and repeated reconnects. Existing recovery tests cover specific scenarios rather than a guarantee that every network failure is transparent.


## State events and recovery policy

`Session.Events()` is a single-consumer channel of ConnectionState snapshots with State, Incoming, Outgoing and Error fields. States are connecting, connected (all three paths each way), degraded (both directions available but missing standbys), recovering (a direction unavailable after setup), and closed. The channel retains the latest changed snapshot and closes on cancellation. Intermediate transitions may be coalesced; it is not an audit log. `Session.State()` returns a current snapshot. Setup progress remains available through OnProgress.

SessionOptions.Recovery accepts these zero-default settings:

| Field | Default |
| --- | --- |
| SetupTimeout | 3 minutes |
| RecoveryTimeout | 90 seconds |
| RouteRetryInterval | 1 second |
| RetransmitInterval | 1 second |
| HeartbeatInterval | 3 seconds |
| PathTimeout | 12 seconds |

Nonzero durations must be between 1 ms and 24 hours, and PathTimeout must exceed HeartbeatInterval. Recovery availability is sampled every second. These settings do not change Bettor's own timeouts or descriptor expiration. Each endpoint chooses its local policy; allow enough recovery time on the still-running peer for a restart.

SendWindow defaults to 16 frames and supports 1–64, each at most 16 KiB. A Write continuously fills free window slots as cumulative acknowledgements arrive, retaining only unacknowledged frames. It is not an adaptive congestion controller. Retransmission starts from the first unacknowledged frame. Each path estimates RTT from frames that have not been retransmitted, using a smoothed estimate and variation. The configured retransmission interval is the initial timeout; measured timeouts range from 250 ms to 30 seconds, and repeated timeouts back off up to 30 seconds. Receivers acknowledge the contiguous prefix and suppress duplicates. Existing frame formats are retained. No absolute throughput improvement is promised: route latency, checkpoint I/O and application write sizes matter.

## Checkpoint and resume contract

Set SessionOptions.StatePath to a new private file for each logical session, on each endpoint that needs restart recovery. The library syncs checkpoint updates before sending new data, acknowledging received data, returning consumed bytes, or completing acknowledgement updates. After the initial atomic snapshot, updates append checksummed state deltas. A new atomic snapshot compacts the journal after 256 records or when its size exceeds 4 MiB. Resume discards an incomplete trailing record; a complete corrupt record is rejected. A failed save stops further writes to that journal until it is reopened. A separate nonblocking file lock prevents two processes from using the same checkpoint. This implementation requires Unix file locking.

The checkpoint contains the private invitation, identity binding, frame counters, unacknowledged outgoing frames, unread incoming frames and the partially consumed read buffer. It is plaintext with owner-only permissions. Keep it private; do not copy an active checkpoint to another machine or restore an older backup into a running conversation. Durable updates still require file syncs under the session lock and can reduce throughput, but routine updates no longer rewrite all queued payloads or sync the directory. Version 1 checkpoints are accepted and upgraded to version 2; older Relaytor versions cannot resume the upgraded files. Ephemeral sessions incur no checkpoint writes.

`Suspend()` saves and stops local activity without sending a logical close. After restart call `client.Resume(ctx, statePath, options)` using the same local contact key. Resume rebuilds authenticated routes from the saved invitation and replays only unacknowledged outgoing frames before accepting new writes. The other endpoint must still have its corresponding state or resume its own checkpoint. If both endpoints restart, both applications must call Resume. This is explicit application startup work, not an OS service that starts itself.

`Close()` and a received logical close mark the checkpoint non-resumable. Context cancellation, route timeout and a process crash leave the last committed state available for explicit resume. Missing, mismatched, unsupported or closed checkpoints are rejected. Do not substitute a fresh session with reset counters for a peer's resumed session.

Bytes already returned by Read belong to the application and are not replayed. A crash after the checkpoint records consumption but before the application commits its own work can lose that work. Conversely, bytes durably submitted by an interrupted Write may still be delivered after Resume even if that Write never returned success. Applications must not blindly resubmit an interrupted payload as new bytes; use application-level message IDs, acknowledgements and durable queues when business-level delivery matters. Routor supplies those semantics separately.

Tests cover sending several frames before the first acknowledgement, bounded window configuration, nonblocking state events, checkpoint ownership, unread-buffer restoration and unacknowledged replay. Bettor's simulated-network fixture also recreates both endpoint session objects from checkpoints and verifies bidirectional traffic through rebuilt circuits. It does not simulate every OS crash or storage failure.

### Reduce the number of standby paths

Set `SessionOptions{PathsPerDirection: 1}` on both endpoints for a session that maintains one path in each direction. Use the same option when resuming. The default maintains three paths per direction. A one-path session still rebuilds a lost route, with an interruption while the replacement connects. Callers can select two paths for one standby. The minimum path setting defaults to the maintained path count and can be lowered separately when early connection matters.

### Resource checks

`./scripts/test.sh -v` includes an idle-session test with 100 endpoint sessions and one or three paths per session. It measures Go heap and goroutines and verifies shutdown releases path goroutines. These in-process `net.Pipe` measurements exclude Bettor circuits, native allocations, network buffers and recovery maintenance, so they are not a production capacity estimate. Tests also cover partial-ACK window refill, bounded retry timing, incremental checkpoints, truncated journal recovery and compaction.

### Adaptive sending and staggered repair

Set `SessionOptions.AdaptiveSendWindow = true` to start each path with up to four frames, grow its window as acknowledgements advance, and halve it on retransmission timeout. `SendWindow` remains the hard cap (1–64 frames). The default keeps the fixed configured window for compatibility. This is a bounded additive-increase/multiplicative-decrease controller, not a complete Internet congestion-control implementation. Receivers still stop acknowledging new frames while their 64-frame queue is full; no new wire fields are required.

Each route lane now keeps its own retry backoff. Consecutive failed attempts grow the delay, capped at 15 seconds unless the configured base interval is longer. Delays have equal jitter, between half and all of the current delay, to spread simultaneous repairs. A successfully established lane resets its backoff. Cancellation interrupts the wait. Recovery and setup deadlines continue to bound the overall operation.

`./scripts/test.sh` includes 100 simultaneous in-memory session transfers with primary-path failures, an adaptive-window slow-reader test, retry bounds and cancellation. These tests exercise stream recovery rather than creating 100 real Bettor circuits. The separate Bettor integration fixture tests prepared routes and recovery through actual local Bettor nodes.

Run `./scripts/benchmark.sh -benchtime=2s -count=3` to compare frame encoding and fixed/adaptive-window transfers. It reports allocations and throughput without the race detector. The transfer benchmark uses `net.Pipe`; its results exclude real network latency, Bettor encryption and durable checkpoints. The reusable encoder writes the known session frame shapes directly into its byte buffer, preserving the existing JSON wire format. Unknown frame kinds use the general JSON encoder. Tests compare all frame shapes against standard JSON encoding.

### Interactive latency and idle memory

Acknowledgements use a single pending cumulative sequence per path. A busy writer sends the latest sequence instead of storing a growing queue of obsolete acknowledgements. There is no batching timer or intentional acknowledgement delay. Duplicate frames still trigger an acknowledgement, allowing recovery when an earlier acknowledgement was lost.

Inbound paths reserve eight ordinary control-frame slots. Outbound paths reserve twice the configured send window plus eight slots, rather than reserving 128 slots on every path. These are queue capacity limits, not delayed-send thresholds.

If acknowledgements stall while another prepared outgoing path exists, a retransmission timeout switches to that alternative and replays unacknowledged frames. The receiver suppresses duplicates. This avoids waiting for the heartbeat timeout to close an otherwise live but stalled connection; it does not guarantee zero delay or prevent underlying packet loss.

Applications can set `MinimumPathsPerDirection: 1` while keeping `PathsPerDirection: 3` to let setup return once one path in each direction is ready. Remaining fallbacks are established in the background. During that initial period fewer fallbacks are available. The default still waits for all configured paths.

See [performance measurements](performance.md) for the tested gains and their limits.
