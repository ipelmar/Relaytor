package relaytor

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

// identity retains existing contact IDs by using the previous contact seed
// location. Bettor's transport identity remains a different key.
func (client *Client) identity() (ed25519.PrivateKey, error) {
	path := client.IdentityPath
	if path == "" {
		directory := filepath.Dir(client.SocketPath)
		if filepath.Base(directory) == "control" {
			directory = filepath.Dir(directory)
		}
		path = filepath.Join(directory, "relaytor.seed")
	}
	seed, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		seed = make([]byte, ed25519.SeedSize)
		if _, err := rand.Read(seed); err != nil {
			return nil, err
		}
		file, err := os.CreateTemp(filepath.Dir(path), ".relaytor-seed-")
		if err != nil {
			return nil, err
		}
		defer os.Remove(file.Name())
		_, writeError := file.Write(seed)
		closeError := file.Close()
		if writeError != nil {
			return nil, writeError
		}
		if closeError != nil {
			return nil, closeError
		}
		if err := os.Link(file.Name(), path); errors.Is(err, os.ErrExist) {
			return client.identity()
		} else if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(seed) != ed25519.SeedSize {
		return nil, errors.New("invalid Relaytor identity seed")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

func contactCertificate(key ed25519.PrivateKey) (tls.Certificate, error) {
	template := x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(1, 0, 0), KeyUsage: x509.KeyUsageDigitalSignature}
	encoded, err := x509.CreateCertificate(rand.Reader, &template, &template, key.Public(), key)
	return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key}, err
}
