// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

const encryptedBlockSize = 4 << 10
const encryptedFrameOverhead = 12 + 16
const encryptedFullFrameSize = encryptedBlockSize + encryptedFrameOverhead

var errInvalidEncryptedObject = errors.New("client: invalid encrypted object")

// encryptObjectID is a keyed, reversible permutation of the whole 256-bit ID
// space. It hides the clear address while preserving a one-to-one mapping for
// object listing and subscription notifications.
func encryptObjectID(key [32]byte, id ObjectID) ObjectID {
	return permuteObjectID(key, id, false)
}

func decryptObjectID(key [32]byte, id ObjectID) ObjectID {
	return permuteObjectID(key, id, true)
}

func permuteObjectID(key [32]byte, id ObjectID, inverse bool) ObjectID {
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte("STQR id v1"))
	var roundKey [32]byte
	copy(roundKey[:], mac.Sum(nil))
	var left, right [16]byte
	copy(left[:], id[:16])
	copy(right[:], id[16:])
	for j := 0; j < 8; j++ {
		round := byte(j)
		if inverse {
			round = byte(7 - j)
		}
		roundInput := right[:]
		if inverse {
			roundInput = left[:]
		}
		mac = hmac.New(sha256.New, roundKey[:])
		mac.Write([]byte("STQR id round v1"))
		mac.Write([]byte{round})
		mac.Write(roundInput)
		sum := mac.Sum(nil)
		if inverse {
			for k := range right {
				right[k] ^= sum[k]
			}
			left, right = right, left
		} else {
			for k := range left {
				left[k] ^= sum[k]
			}
			left, right = right, left
		}
	}
	var result ObjectID
	copy(result[:16], left[:])
	copy(result[16:], right[:])
	clear(roundKey[:])
	return result
}

func encryptedAAD(id ObjectID, index uint64) []byte {
	aad := make([]byte, 0, len("STQR object v1\x00")+len(id)+8)
	aad = append(aad, "STQR object v1\x00"...)
	aad = append(aad, id[:]...)
	aad = binary.LittleEndian.AppendUint64(aad, index)
	return aad
}

func encryptObjectBlock(key [32]byte, id ObjectID, index uint64, cleartext []byte) ([]byte, error) {
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	return encryptObjectBlockWithNonce(key, id, index, cleartext, nonce)
}

func encryptObjectBlockWithNonce(key [32]byte, id ObjectID, index uint64, cleartext []byte, nonce [12]byte) ([]byte, error) {
	if len(cleartext) > encryptedBlockSize {
		return nil, ErrTooLarge
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 12, 12+len(cleartext)+aead.Overhead())
	copy(frame, nonce[:])
	return aead.Seal(frame, frame[:12], cleartext, encryptedAAD(id, index)), nil
}

func decryptObjectBlock(key [32]byte, id ObjectID, index uint64, frame []byte) ([]byte, error) {
	if len(frame) < encryptedFrameOverhead || len(frame) > encryptedFullFrameSize {
		return nil, errInvalidEncryptedObject
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	result, err := aead.Open(nil, frame[:12], frame[12:], encryptedAAD(id, index))
	if err != nil {
		return nil, errInvalidEncryptedObject
	}
	return result, nil
}

// encryptedPlainLength rejects gaps and incomplete framing. The final block
// may be short; a full block is always exactly encryptedFullFrameSize bytes.
func encryptedPlainLength(cipherLength uint64) (uint64, error) {
	full, tail := cipherLength/encryptedFullFrameSize, cipherLength%encryptedFullFrameSize
	if tail != 0 && tail < encryptedFrameOverhead || tail == encryptedFrameOverhead && full != 0 || cipherLength == 0 {
		return 0, errInvalidEncryptedObject
	}
	plain := full * encryptedBlockSize
	if tail != 0 {
		plain += tail - encryptedFrameOverhead
	}
	return plain, nil
}

func encryptedCipherLength(plainLength uint64) (uint64, error) {
	full, tail := plainLength/encryptedBlockSize, plainLength%encryptedBlockSize
	if full > (^uint64(0)-encryptedFullFrameSize)/encryptedFullFrameSize {
		return 0, ErrRange
	}
	length := full * encryptedFullFrameSize
	if tail != 0 || plainLength == 0 {
		if length > ^uint64(0)-tail-encryptedFrameOverhead {
			return 0, ErrRange
		}
		length += tail + encryptedFrameOverhead
	}
	return length, nil
}

func encryptObjectBytes(key [32]byte, id ObjectID, cleartext []byte) ([]byte, error) {
	length, err := encryptedCipherLength(uint64(len(cleartext)))
	if err != nil || length > uint64(^uint(0)>>1) {
		return nil, ErrTooLarge
	}
	out := make([]byte, 0, int(length))
	for index := uint64(0); len(cleartext) > 0 || index == 0; index++ {
		n := min(len(cleartext), encryptedBlockSize)
		frame, err := encryptObjectBlock(key, id, index, cleartext[:n])
		if err != nil {
			return nil, err
		}
		out = append(out, frame...)
		cleartext = cleartext[n:]
	}
	return out, nil
}

func decryptObjectBytes(key [32]byte, id ObjectID, ciphertext []byte) ([]byte, error) {
	plainLength, err := encryptedPlainLength(uint64(len(ciphertext)))
	if err != nil || plainLength > uint64(^uint(0)>>1) {
		return nil, errInvalidEncryptedObject
	}
	out := make([]byte, 0, int(plainLength))
	for index := uint64(0); len(ciphertext) > 0; index++ {
		n := min(len(ciphertext), encryptedFullFrameSize)
		frame := ciphertext[:n]
		cleartext, err := decryptObjectBlock(key, id, index, frame)
		if err != nil || n == encryptedFullFrameSize && len(cleartext) != encryptedBlockSize {
			return nil, errInvalidEncryptedObject
		}
		out = append(out, cleartext...)
		ciphertext = ciphertext[n:]
	}
	return out, nil
}
