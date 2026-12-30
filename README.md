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

Requires Bettor's version 3 primitive API. Update both endpoints and relay nodes. Recovery survives circuit failures while both endpoint processes remain alive; it does not persist across process restarts.

Read the [detailed guide](docs/README.md) for architecture, recovery semantics, identity paths, and tests.

## Development

```sh
./scripts/test.sh
```

Source is under `src/`; documentation is under `docs/`. Licensed under [MIT](LICENSE).
