# Relaytor

Relaytor is a Go client library for starting an authenticated byte-stream session through a local [Bettor](https://github.com/ipelmar/Bettor) node. Applications use contact IDs and `net.Conn`; they do not handle circuits, DHT routing, or relay identities.

## Quick start

```sh
go get github.com/ipelmar/Relaytor
```

Create a client with the Bettor worker's local socket. The default Bettor socket is `~/.local/share/bettor/control/relaytor.sock`.

```go
client := relaytor.NewClient(socketPath)

status, err := client.Status(ctx)
if err != nil {
	return err
}
fmt.Println("my contact ID:", status.ContactID)

recipientID, err := relaytor.ParseContactID(os.Getenv("CONTACT_ID"))
if err != nil {
	return err
}

session, err := client.Call(ctx, recipientID, relaytor.SessionOptions{
	OnProgress: func(text string) { log.Println(text) },
})
if err != nil {
	return err
}
defer session.Close()

// Session is a bidirectional net.Conn. It carries arbitrary bytes.
if _, err := session.Write([]byte{0x00, 0xff, '\n'}); err != nil {
	return err
}
```

For incoming calls, poll `Client.Incoming(ctx)`. It returns a private `Invite` and caller ID when a notice is waiting. Pass that invite to `Client.Accept(ctx, invite, options)`. `Client.Listen` supports direct private invites.

## API boundary

Relaytor's public Go API is the application-facing session contract. Bettor remains the network provider: it verifies work identities, discovers peers, builds onion circuits, and transfers raw stream frames through its local socket API. Relaytor applications depend on this module and do not import Bettor internals.

The local protocol is versioned independently from this Go API. Raw streams use bounded base64 encoded frames over Bettor's owner-only Unix socket and expose a standard `net.Conn` to applications. A session is live only while both the application and its Bettor process remain running. This release does not yet promise automatic session resumption or redundant paths.

Contact IDs are stable Relaytor keys and are not libp2p peer IDs. Treat invitations as secrets and share contact IDs over a channel you trust.

## Development

```sh
go test ./...
go vet ./...
```

## License

MIT. See [LICENSE](LICENSE).
