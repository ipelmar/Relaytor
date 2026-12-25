package relaytor

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var ErrNoProvidersFound = errors.New("no Bettor-IPFS providers found")

const ProviderRecordLifetime = 24 * time.Hour
const maximumProvidersPerCID = 128

type Provider struct {
	BettorPeerID      string    `json:"bettor_peer_id"`
	RelaytorContactID ContactID `json:"relaytor_contact_id"`
}
type ProviderRecord struct {
	Issued    int64      `json:"issued"`
	Expires   int64      `json:"expires"`
	Providers []Provider `json:"providers"`
	PublicKey string     `json:"public_key"`
	Signature string     `json:"signature"`
}

func providerRecordKey(cid string) string { return "/bettor-ipfs/" + cid }
func providerRecordPayload(record ProviderRecord) []byte {
	record.Signature = ""
	data, _ := json.Marshal(record)
	return data
}
func (client *Client) AdvertiseProviders(ctx context.Context, cid string, providers []Provider) error {
	if len(providers) == 0 || len(providers) > maximumProvidersPerCID {
		return errors.New("invalid provider count")
	}
	key, err := client.identity()
	if err != nil {
		return err
	}
	issuedAt := time.Now()
	record := ProviderRecord{Issued: issuedAt.UnixNano(), Expires: issuedAt.Add(ProviderRecordLifetime).UnixNano(), Providers: providers, PublicKey: base64.RawURLEncoding.EncodeToString(key.Public().(ed25519.PublicKey))}
	record.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, providerRecordPayload(record)))
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = client.directory(ctx, "provider-put", providerRecordKey(cid), encoded)
	return err
}
func (client *Client) FindProviders(ctx context.Context, cid string) ([]Provider, error) {
	encoded, err := client.directory(ctx, "provider-get", providerRecordKey(cid), nil)
	if err != nil {
		return nil, err
	}
	if len(encoded) == 0 {
		return nil, ErrNoProvidersFound
	}
	var record ProviderRecord
	if err := json.Unmarshal(encoded, &record); err != nil {
		return nil, err
	}
	now := time.Now()
	if record.Issued > now.Add(time.Minute).UnixNano() || record.Expires <= now.UnixNano() || record.Expires-record.Issued > int64(ProviderRecordLifetime) {
		return nil, errors.New("provider record expired or invalid")
	}
	public, err := base64.RawURLEncoding.DecodeString(record.PublicKey)
	if err != nil || len(public) != ed25519.PublicKeySize {
		return nil, errors.New("provider key invalid")
	}
	signature, err := base64.RawURLEncoding.DecodeString(record.Signature)
	if err != nil || !ed25519.Verify(ed25519.PublicKey(public), providerRecordPayload(record), signature) {
		return nil, errors.New("provider record signature invalid")
	}
	if len(record.Providers) == 0 || len(record.Providers) > maximumProvidersPerCID {
		return nil, fmt.Errorf("provider record count invalid: %d", len(record.Providers))
	}
	for _, provider := range record.Providers {
		if provider.BettorPeerID == "" || provider.RelaytorContactID == "" {
			return nil, errors.New("provider record identity incomplete")
		}
	}
	return record.Providers, nil
}
