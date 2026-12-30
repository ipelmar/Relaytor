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

Frames are bounded to 16 KiB. The sender retains one unacknowledged frame, retries after path failure or a missing acknowledgement, and advances only after acknowledgement. The recipient suppresses duplicates across all paths and queues data in order. Its queue is bounded to 64 frames, so a slow reader causes backpressure. A successful `Write` confirms receipt into the remote session queue, not that the remote application has processed the bytes.

Paths exchange heartbeat frames every three seconds and use bounded I/O deadlines. Complete path loss can recover by publishing and finding fresh descriptors while the same Session remains open. If either direction remains unavailable for 90 seconds, the session fails. `PathStatus` reports current incoming/outgoing counts. Replenishment is a target, not a guarantee when the network lacks healthy relays.

`Session` implements `Read`, `Write`, `Close`, `LocalAddr`, `RemoteAddr`, and deadline methods. Read and write may run concurrently. A write deadline failure terminates the logical session because delivery of its pending frame is uncertain; establish a new session rather than silently skipping data. Read deadlines can be reset without closing the session. Application addresses are contact IDs, not peer IP addresses.

Call `Close` for a graceful shutdown before cancelling its context. Close sends a control message and waits up to one second for acknowledgement. Context cancellation promptly aborts local work. If every route is already broken, graceful close cannot reach the peer; its recovery timeout eventually ends the call. Process restarts lose session state and require a fresh conversation.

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

The API is a live byte stream. Offline storage, multi-device identity sharing, persistence across restarts, and application message histories are outside its scope.

## Current behavior and next work

Read deadlines apply even when received bytes are buffered; resetting the deadline permits subsequent reads. Frame acknowledgements describe delivery to the remote session queue, not application processing.

The next reliability priorities are session lifecycle notifications for applications, configurable recovery policy, and throughput improvements beyond one unacknowledged frame at a time. Durable session resumption across process restarts would need an explicit persisted protocol design; it is not implemented. Offline message queues belong in applications or a separate service above this live-stream library.

For release verification, exercise interrupted writes, slow readers, all-path loss, Bettor restarts and repeated reconnects. Existing recovery tests cover specific scenarios rather than a guarantee that every network failure is transparent.
