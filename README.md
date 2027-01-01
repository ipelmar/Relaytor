# Relaytor

[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Relaytor is a Go library for private contact-ID connections over [Bettor](https://github.com/ipelmar/Bettor). It prepares receive chains, exchanges encrypted DHT capabilities, authenticates contacts, and maintains standby paths so applications can keep using the same byte stream after route failures.

[Routor](https://github.com/ipelmar/Routor) uses it for terminal chat. [StorTor](https://github.com/ipelmar/Stortor) uses it for content sharing. Other applications can send arbitrary bytes through the same API. Relaytor is a library, not a separate daemon to start.

## Quick start

Run a current Bettor node with mining and discovery enabled, then add the library:

```sh
go get github.com/ipelmar/Relaytor/src/relaytor
```

```go
import "github.com/ipelmar/Relaytor/src/relaytor"

client := relaytor.NewClient(socketPath)
recipient, err := relaytor.ParseContactID(contactID)
if err != nil { return err }
session, err := client.Call(ctx, recipient, relaytor.SessionOptions{})
if err != nil { return err }
defer session.Close()
_, err = session.Write([]byte{0x00, 0xff, '\n'})
```

The recipient polls `Incoming` and passes its invitation to `Accept`. `CreateInvite` and `Listen` support private invitations shared separately. Sessions implement `net.Conn` and expose `PathStatus`.

Requires Bettor's version 3 primitive API. Update both endpoints and relay nodes. Ordinary sessions recover circuit failures in memory. Opt-in private checkpoints support explicit resume after endpoint restart; applications still own their message history and consumed data.

Read the [detailed guide](docs/README.md) for architecture, recovery semantics, identity paths, and tests.

## Development

```sh
./scripts/test.sh
```

Source is under `src/`; documentation is under `docs/`. Licensed under [MIT](LICENSE).


## Session controls and restart recovery

```go
options := relaytor.SessionOptions{
    SendWindow: 16, // 16 KiB frames; supported range 1–64
    Recovery: relaytor.RecoveryOptions{
        RecoveryTimeout: 5 * time.Minute,
    },
    StatePath: "/private/app/session.json", // optional, use a new path per session
}
session, err := client.Call(ctx, recipient, options)
```

Read `session.Events()` for connecting, connected, degraded, recovering and closed snapshots, or call `session.State()`. Slow subscribers receive the latest state without blocking network I/O.

With StatePath enabled, use `session.Suspend()` for planned shutdown and `client.Resume(ctx, path, options)` after restarting. The same contact identity is required. Both endpoints need checkpoints to resume after both restart. `Close()` intentionally ends the session and makes its checkpoint non-resumable. See the [checkpoint contract](docs/README.md#checkpoint-and-resume-contract) before using persistent streams.

Adaptive send windows, staggered route repair, load tests and benchmark commands are covered in [the detailed guide](docs/README.md#adaptive-sending-and-staggered-repair).
