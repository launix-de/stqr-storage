// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/launix-de/stqr-storage/internal/udpwire"
	"golang.org/x/crypto/hkdf"
	"golang.org/x/crypto/pbkdf2"
)

// PublicCredential is the versioned account credential. The signing key proves
// possession during login; the X25519 key supports sealed messages to the same
// account. Neither private key nor a password-derived verifier is sent or stored.
type PublicCredential struct {
	Salt       [16]byte
	SigningKey ed25519.PublicKey
	EncryptKey []byte
}

func NewPublicCredential(password string) (string, error) {
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return "", err
	}
	_, credential, err := DeriveCredential(password, salt)
	return credential, err
}

// DeriveCredential reconstructs both private keys from a password and the
// public salt. Separate halves of PBKDF2 output prevent cross-protocol key use.
func DeriveCredential(password string, salt [16]byte) (ed25519.PrivateKey, string, error) {
	if len(password) == 0 {
		return nil, "", errors.New("empty password")
	}
	material := pbkdf2.Key([]byte(password), append([]byte("STQR public credential v1\x00"), salt[:]...), 200000, 64, sha256.New)
	defer clear(material)
	sign := ed25519.NewKeyFromSeed(material[:32])
	encrypt, err := ecdh.X25519().NewPrivateKey(material[32:])
	if err != nil {
		return nil, "", err
	}
	return sign, "stqr-pk1:" + hex.EncodeToString(salt[:]) + ":" + hex.EncodeToString(sign.Public().(ed25519.PublicKey)) + ":" + hex.EncodeToString(encrypt.PublicKey().Bytes()), nil
}

// SealForCredential encrypts an opaque message to the account's X25519 key.
// The ephemeral public key and nonce are included in the output; AES-GCM
// authenticates them as additional data. Signing uses the separate Ed25519 key.
func SealForCredential(raw string, plaintext []byte) ([]byte, error) {
	c, err := ParsePublicCredential(raw)
	if err != nil {
		return nil, err
	}
	eph, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	peer, err := ecdh.X25519().NewPublicKey(c.EncryptKey)
	if err != nil {
		return nil, err
	}
	secret, err := eph.ECDH(peer)
	if err != nil {
		return nil, err
	}
	key, err := sealedKey(secret, eph.PublicKey().Bytes(), c.EncryptKey)
	clear(secret)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	clear(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 1+32+12)
	frame[0] = 1
	copy(frame[1:], eph.PublicKey().Bytes())
	if _, err := rand.Read(frame[33:]); err != nil {
		return nil, err
	}
	return aead.Seal(frame, frame[33:], plaintext, frame[:33]), nil
}

func OpenCredential(password, raw string, frame []byte) ([]byte, error) {
	c, err := ParsePublicCredential(raw)
	if err != nil {
		return nil, err
	}
	if len(frame) < 1+32+12+16 || frame[0] != 1 {
		return nil, errors.New("invalid sealed credential frame")
	}
	material := pbkdf2.Key([]byte(password), append([]byte("STQR public credential v1\x00"), c.Salt[:]...), 200000, 64, sha256.New)
	defer clear(material)
	private, err := ecdh.X25519().NewPrivateKey(material[32:])
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(hex.EncodeToString(private.PublicKey().Bytes()), hex.EncodeToString(c.EncryptKey)) {
		return nil, errors.New("wrong password")
	}
	peer, err := ecdh.X25519().NewPublicKey(frame[1:33])
	if err != nil {
		return nil, err
	}
	secret, err := private.ECDH(peer)
	if err != nil {
		return nil, err
	}
	key, err := sealedKey(secret, frame[1:33], c.EncryptKey)
	clear(secret)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	clear(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return aead.Open(nil, frame[33:45], frame[45:], frame[:33])
}

func sealedKey(secret, ephemeral, recipient []byte) ([]byte, error) {
	info := append([]byte("STQR sealed credential v1\x00"), ephemeral...)
	info = append(info, recipient...)
	key := make([]byte, 32)
	_, err := io.ReadFull(hkdf.New(sha256.New, secret, nil, info), key)
	return key, err
}

func ParsePublicCredential(raw string) (PublicCredential, error) {
	parts := strings.Split(raw, ":")
	if len(parts) != 4 || parts[0] != "stqr-pk1" {
		return PublicCredential{}, errors.New("invalid public credential")
	}
	var c PublicCredential
	salt, a := hex.DecodeString(parts[1])
	sign, b := hex.DecodeString(parts[2])
	enc, d := hex.DecodeString(parts[3])
	if a != nil || b != nil || d != nil || len(salt) != 16 || len(sign) != ed25519.PublicKeySize || len(enc) != 32 {
		return c, errors.New("invalid public credential")
	}
	if _, err := ecdh.X25519().NewPublicKey(enc); err != nil {
		return c, err
	}
	copy(c.Salt[:], salt)
	c.SigningKey = sign
	c.EncryptKey = enc
	return c, nil
}

func ChallengeMessage(username, nonce string) []byte {
	return []byte("challenge=STQR auth v1\x00" + username + "\x00" + nonce)
}

// AuthenticationHeaders obtains a short-lived proof for a public-key account.
func AuthenticationHeaders(ctx context.Context, endpoint, username, password string) (http.Header, error) {
	return authenticationHeaders(ctx, endpoint, username, password, nil)
}

func authenticationHeaders(ctx context.Context, endpoint, username, password string, public *string) (http.Header, error) {
	if username == "" || password == "" {
		return nil, errors.New("username and password are required")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	if u.Scheme == "ws" {
		u.Scheme = "http"
	} else if u.Scheme == "wss" {
		u.Scheme = "https"
	}
	u.Path, u.RawQuery = "/api/auth/challenge", "username="+url.QueryEscape(username)
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	response, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		message := "challenge request failed"
		var rejection struct {
			Error string `json:"error"`
		}
		if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&rejection) == nil && rejection.Error != "" {
			message = rejection.Error
		}
		return nil, &StatusError{Status: response.StatusCode, Message: message}
	}
	var challenge udpwire.Challenge
	if err := json.NewDecoder(response.Body).Decode(&challenge); err != nil {
		return nil, err
	}
	return signChallenge(username, password, public, challenge)
}
func signChallenge(username, password string, public *string, challenge udpwire.Challenge) (http.Header, error) {
	headers := http.Header{}
	salt, err := hex.DecodeString(challenge.Salt)
	if err != nil || len(salt) != 16 || len(challenge.Nonce) != 64 {
		return nil, ErrProtocol
	}
	var fixed [16]byte
	copy(fixed[:], salt)
	private, credential, err := DeriveCredential(password, fixed)
	if err != nil {
		return nil, err
	}
	defer clear(private)
	if public != nil {
		*public = credential
	}
	headers.Set("Authorization", "STQR "+username+":"+challenge.Nonce+":"+hex.EncodeToString(ed25519.Sign(private, ChallengeMessage(username, challenge.Nonce))))
	return headers, nil
}
