// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func TestEncryptedBucketCryptoRoundTripAndBinding(t *testing.T) {
	var key [32]byte
	var id ObjectID
	for i := range key {
		key[i] = byte(i + 1)
		id[i] = byte(i * 7)
	}
	wireID := encryptObjectID(key, id)
	if got := hex.EncodeToString(wireID[:]); got != "0f18e40a1735b2ec8b57a705b6ea91ad141ec8876bc89b6f603a9e01f93b8371" {
		t.Fatalf("cross-client ID vector changed: %s", got)
	}
	if wireID == id || decryptObjectID(key, wireID) != id {
		t.Fatal("object ID permutation is not reversible")
	}
	for n := 0; n <= encryptedBlockSize; n += 4096 {
		cleartext := bytes.Repeat([]byte{0xa5}, n)
		frame, err := encryptObjectBlock(key, id, 3, cleartext)
		if err != nil {
			t.Fatal(err)
		}
		if len(frame) != n+encryptedFrameOverhead {
			t.Fatalf("frame length %d for clear length %d", len(frame), n)
		}
		opened, err := decryptObjectBlock(key, id, 3, frame)
		if err != nil || !bytes.Equal(opened, cleartext) {
			t.Fatalf("decrypt length %d: %v", n, err)
		}
		if _, err := decryptObjectBlock(key, id, 4, frame); !errors.Is(err, errInvalidEncryptedObject) {
			t.Fatal("block index was not authenticated")
		}
		other := id
		other[0]++
		if _, err := decryptObjectBlock(key, other, 3, frame); !errors.Is(err, errInvalidEncryptedObject) {
			t.Fatal("object identity was not authenticated")
		}
		frame[len(frame)-1] ^= 1
		if _, err := decryptObjectBlock(key, id, 3, frame); !errors.Is(err, errInvalidEncryptedObject) {
			t.Fatal("modified ciphertext authenticated")
		}
	}
}

func TestEncryptedFrameCrossClientVector(t *testing.T) {
	var key [32]byte
	var id ObjectID
	var nonce [12]byte
	for i := range key {
		key[i] = byte(i + 1)
		id[i] = byte(i)
	}
	for i := range nonce {
		nonce[i] = byte(i)
	}
	frame, err := encryptObjectBlockWithNonce(key, id, 0, []byte("abc"), nonce)
	if err != nil {
		t.Fatal(err)
	}
	const expected = "000102030405060708090a0b105262e11aa3c587a633f29b07c52b289a81c2"
	if got := hex.EncodeToString(frame); got != expected {
		t.Fatalf("frame vector changed: %s", got)
	}
}

func TestEncryptedBucketLengthRejectsBrokenFraming(t *testing.T) {
	for _, n := range []uint64{0, 1, 27, encryptedFullFrameSize + 1, encryptedFullFrameSize + 27, encryptedFullFrameSize + 28} {
		if _, err := encryptedPlainLength(n); !errors.Is(err, errInvalidEncryptedObject) {
			t.Fatalf("invalid cipher length %d accepted", n)
		}
	}
	for _, tc := range []struct{ cipher, plain uint64 }{{28, 0}, {29, 1}, {encryptedFullFrameSize, encryptedBlockSize}, {encryptedFullFrameSize + 29, encryptedBlockSize + 1}} {
		plain, err := encryptedPlainLength(tc.cipher)
		if err != nil || plain != tc.plain {
			t.Fatalf("cipher %d: plain %d, err %v", tc.cipher, plain, err)
		}
	}
}

func TestEncryptedBucketMultiBlockEncoding(t *testing.T) {
	var key [32]byte
	var id ObjectID
	key[0], id[0] = 4, 9
	for _, n := range []int{0, 1, encryptedBlockSize - 1, encryptedBlockSize, encryptedBlockSize + 1, 2*encryptedBlockSize + 17} {
		cleartext := bytes.Repeat([]byte{0x2a}, n)
		frame, err := encryptObjectBytes(key, id, cleartext)
		if err != nil {
			t.Fatal(err)
		}
		length, err := encryptedCipherLength(uint64(n))
		if err != nil || uint64(len(frame)) != length {
			t.Fatalf("encoded length for %d: %d / %d, %v", n, len(frame), length, err)
		}
		opened, err := decryptObjectBytes(key, id, frame)
		if err != nil || !bytes.Equal(opened, cleartext) {
			t.Fatalf("multi-block roundtrip for %d: %v", n, err)
		}
		if len(frame) > encryptedFullFrameSize {
			frame[encryptedFullFrameSize+13] ^= 1
			if _, err := decryptObjectBytes(key, id, frame); !errors.Is(err, errInvalidEncryptedObject) {
				t.Fatal("swapped block bytes accepted")
			}
		}
	}
}

func TestEncryptedBucketReadSeekerReplaysStableCiphertext(t *testing.T) {
	var key [32]byte
	var id ObjectID
	key[0], id[0] = 3, 5
	cleartext := bytes.Repeat([]byte("source"), 300000)
	reader, err := newEncryptedReadSeeker(bytes.NewReader(cleartext), uint64(len(cleartext)), key, id)
	if err != nil {
		t.Fatal(err)
	}
	first, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(len(first)) != reader.cipherLength {
		t.Fatal("streaming ciphertext length mismatch")
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	second, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatal("retry changed ciphertext", err)
	}
	opened, err := decryptObjectBytes(key, id, first)
	if err != nil || !bytes.Equal(opened, cleartext) {
		t.Fatal("streamed payload did not decrypt", err)
	}
}

func TestEncryptedBucketAppendFrameGeometry(t *testing.T) {
	var key [32]byte
	var id ObjectID
	key[0], id[0] = 2, 8
	for _, initialLength := range []int{0, 1, encryptedBlockSize - 1, encryptedBlockSize, encryptedBlockSize + 1} {
		initial := bytes.Repeat([]byte{0x19}, initialLength)
		oldCipher, err := encryptObjectBytes(key, id, initial)
		if err != nil {
			t.Fatal(err)
		}
		appended := bytes.Repeat([]byte{0x34}, encryptedBlockSize+9)
		index := uint64(initialLength / encryptedBlockSize)
		cipherOff := index * encryptedFullFrameSize
		oldTail := initial[index*encryptedBlockSize:]
		span, err := encryptBlocksFrom(key, id, index, append(bytes.Clone(oldTail), appended...))
		if err != nil {
			t.Fatal(err)
		}
		replacement := append(bytes.Clone(oldCipher[:cipherOff]), span...)
		opened, err := decryptObjectBytes(key, id, replacement)
		if err != nil || !bytes.Equal(opened, append(initial, appended...)) {
			t.Fatalf("append geometry from %d: %v", initialLength, err)
		}
	}
}
