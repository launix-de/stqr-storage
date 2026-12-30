// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
)

func nativeKey(i int) indexKey {
	k := indexKey{0, 7}
	// Permutations over uint64 give deterministic non-sequential object IDs.
	binary.BigEndian.PutUint64(k[17:], uint64(i)*0x9e3779b97f4a7c15)
	binary.BigEndian.PutUint64(k[41:], uint64(i))
	return k
}

func TestCompactNativeRank(t *testing.T) {
	id := testID(12)
	for _, shape := range []string{"random", "sequential", "collisions", "short"} {
		n := treeNode{kind: treeObjects}
		for i := 0; i < 96; i++ {
			k := nativeKey(i)
			switch shape {
			case "sequential":
				k = objectKey(testKey(uint64(i)))
			case "collisions":
				k[17], k[18] = byte(i%2*255), byte(i%2*255)
			case "short":
				n.level = 1
				clear(k[19:])
			}
			n.entries = append(n.entries, treeEntry{key: k, value: uint64(i + 1)})
		}
		sort.Slice(n.entries, func(i, j int) bool { return lessKey(n.entries[i].key, n.entries[j].key) })
		data := encodeCompact(n, id, 1)
		p, err := parseRawTreePage(data, id)
		if err != nil || p.width == 0 {
			t.Fatal(shape, err)
		}
		if shape == "short" && p.width != 19 {
			t.Fatal("separator was not shortened", p.width)
		}
		for i, e := range n.entries {
			if p.entry(i) != e {
				t.Fatal(shape, i, "roundtrip")
			}
			for _, probe := range []indexKey{e.key, nativeKey(i + 10000), {}, {255}} {
				for _, strict := range []bool{false, true} {
					want := sort.Search(len(n.entries), func(i int) bool { k := n.entries[i].key; return !lessKey(k, probe) && (!strict || k != probe) })
					if p.compactLower(&probe, strict, false) != want || p.lower(probe, strict) != want {
						t.Fatal(shape, i, strict, probe, want)
					}
				}
			}
		}
		if a := testing.AllocsPerRun(100, func() {
			q, err := parseRawTreePage(data, id)
			if err != nil || q.lower(n.entries[50].key, false) != 50 {
				panic("lookup")
			}
		}); a != 0 {
			t.Fatal("raw lookup allocated", a)
		}
	}
}

func TestCompactNativeValidation(t *testing.T) {
	id := testID(17)
	n := treeNode{kind: treeObjects}
	for i := 0; i < 96; i++ {
		n.entries = append(n.entries, treeEntry{key: objectKey(testKey(uint64(i)))})
	}
	good := encodeCompact(n, id, 1)
	if _, err := parseRawTreePage(good, id); err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(good)
	bad[128] ^= 1
	if _, err := parseRawTreePage(bad, id); err != ErrCorrupt {
		t.Fatal("accepted bad CRC", err)
	}
	for _, change := range []func([]byte){
		func(b []byte) { b[32] = 48 },
		func(b []byte) { b[33] = 48 },
		func(b []byte) { b[4] = treeReceipts },
		func(b []byte) { diskOrder.PutUint16(b[6:], 113) },
		func(b []byte) { b[suffixStart-1] ^= 1 },
		func(b []byte) { b[16] ^= 1 },
		func(b []byte) { copy(b[headStart+2*64:], b[headStart+2*63:headStart+2*64]) },
		func(b []byte) { diskOrder.PutUint16(b[headStart+2*95:], 0x8001) },
	} {
		b := bytes.Clone(good)
		change(b)
		sealCompact(b, 2, PageSize-4)
		if _, err := parseRawTreePage(b, id); err != ErrCorrupt {
			t.Fatal("accepted corrupt page", err)
		}
	}
}

func TestCompactNativeBranchChecks(t *testing.T) {
	id := testID(31)
	n := treeNode{kind: treeObjects, level: 1, entries: []treeEntry{
		{key: indexKey{0, 7}, value: dataStart}, {key: indexKey{0, 9}, value: dataStart + PageSize},
	}}
	b := encodeCompact(n, id, 1)
	if p, e := parseRawTreePage(b, id); e != nil || p.entry(1) != n.entries[1] {
		t.Fatal("valid branch", e)
	}
	for _, at := range []int{headStart, suffixStart, PageSize - 5, PageSize - 1} {
		bad := bytes.Clone(b)
		bad[at] ^= 1
		if _, e := parseRawTreePage(bad, id); e != ErrCorrupt {
			t.Fatal("accepted damaged branch", at, e)
		}
	}
}
func TestCompactNativeMixedTree(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	defer v.Close()
	v.mu.Lock()
	defer v.mu.Unlock()
	tx := v.transaction()
	defer tx.close()
	left, right := uint64(2<<20), uint64(3<<20)
	a, b := treeNode{kind: treeObjects}, treeNode{kind: treeObjects}
	for i := 0; i < 100; i++ {
		e := treeEntry{key: objectKey(testKey(uint64(i))), value: uint64(i + 1)}
		if i < 50 {
			a.entries = append(a.entries, e)
		} else {
			b.entries = append(b.entries, e)
		}
	}
	root := treeNode{kind: treeObjects, level: 1, entries: []treeEntry{tx.summary(left, a), tx.summary(right, b)}}
	tx.sb.Format = 8
	tx.putNode(left, a)
	tx.putNode(right, b)
	tx.putNode(tx.sb.ObjectRoot, root)
	before := tx.pages[left]
	original := bytes.Clone(before)
	// Treat the previous transaction's page as borrowed.
	tx.prepaidPages = map[uint64]bool{left: true}
	tx.sb.Format = compactFormat
	if err := tx.set(&tx.sb.ObjectRoot, a.entries[12].key, 801); err != nil {
		t.Fatal(err)
	}
	if string(tx.pages[left][:4]) != "BPT3" || string(tx.pages[right][:4]) != "BPT2" || !bytes.Equal(before, original) {
		t.Fatal("lazy upgrade or preimage ownership")
	}
	view := &Volume{dev: v.dev, sb: tx.sb, limit: v.limit, overlay: tx}
	for i := 0; i < 100; i++ {
		got, err := view.lookupView(objectKey(testKey(uint64(i))))
		want := uint64(i + 1)
		if i == 12 {
			want = 801
		}
		if err != nil || got != want {
			t.Fatal(i, got, err)
		}
	}
	scratch := tx.pages[left]
	if err := tx.set(&tx.sb.ObjectRoot, a.entries[12].key, 901); err != nil {
		t.Fatal(err)
	}
	if &tx.pages[left][0] != &scratch[0] {
		t.Fatal("private edit replaced the redo image")
	}
}

func TestCompactNativeMutation(t *testing.T) {
	v, _ := memoryVolume(t, 64<<20)
	defer v.Close()
	v.mu.Lock()
	defer v.mu.Unlock()
	tx := v.transaction()
	defer tx.close()
	const size = 12000
	keys := make([]indexKey, size)
	values := make([]uint64, size)
	for i := range keys {
		keys[i] = nativeKey(i)
		keys[i][1] = byte(i % 32)
	}
	rng := rand.New(rand.NewSource(27))
	for round := 0; round < 4; round++ {
		for _, i := range rng.Perm(size) {
			if round == 1 && i%2 == 1 || round == 3 {
				if err := tx.remove(&tx.sb.ObjectRoot, keys[i]); err != nil {
					t.Fatal(i, err)
				}
				values[i] = 0
			} else {
				values[i] = uint64(round*size + i + 1)
				if err := tx.set(&tx.sb.ObjectRoot, keys[i], values[i]); err != nil {
					t.Fatal(i, err)
				}
			}
		}
		view := &Volume{dev: v.dev, sb: tx.sb, limit: v.limit, overlay: tx}
		root, err := view.rawTreePage(tx.sb.ObjectRoot)
		if err != nil {
			t.Fatal(err)
		}
		if round == 0 && root.level < 2 {
			t.Fatal("missing root split")
		}
		if round == 3 && (root.level != 0 || root.count != 0) {
			t.Fatal("empty tree", root.level, root.count)
		}
		var expected []indexKey
		for i, k := range keys {
			got, err := view.lookupView(k)
			if err != nil || got != values[i] {
				t.Fatal(round, i, got, values[i], err)
			}
			if values[i] != 0 {
				expected = append(expected, k)
			}
		}
		sort.Slice(expected, func(i, j int) bool { return lessKey(expected[i], expected[j]) })
		if len(expected) == 0 {
			continue
		}
		lo, hi := len(expected)/4, 3*len(expected)/4
		j := lo
		err = view.walkIndexView(&expected[lo], &expected[hi], func(x indexEntry) error {
			if j >= hi || x.Key != expected[j] {
				t.Fatal("range scan", round, j)
			}
			j++
			return nil
		})
		if err != nil || j != hi {
			t.Fatal(round, j, hi, err)
		}
	}
}

func BenchmarkCompactNative(b *testing.B) {
	for _, format := range []uint16{8, 9} {
		b.Run(fmt.Sprintf("format%d", format), func(b *testing.B) {
			v, err := New(filepath.Join(b.TempDir(), "index.vol"), 64<<20, SSD)
			if err != nil {
				b.Fatal(err)
			}
			defer v.Close()
			v.mu.Lock()
			defer v.mu.Unlock()
			v.sb.Format = format
			const count = 4096
			for start := 0; start < count; start += 128 {
				tx := v.transaction()
				for i := start; i < start+128; i++ {
					if err := tx.set(&tx.sb.ObjectRoot, nativeKey(i), uint64(i+1)); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.commit(false); err != nil {
					b.Fatal(err)
				}
			}
			b.Run("lookup", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					id := i & (count - 1)
					got, err := v.lookupView(nativeKey(id))
					if err != nil || got != uint64(id+1) {
						b.Fatal(id, got, err)
					}
				}
			})
			// The previous format may use the decoded LRU on published views.
			// Measure that path independently of raw lookupView.
			pub, err := v.acquirePublishedRead()
			if err != nil {
				b.Fatal(err)
			}
			defer pub.release()
			b.Run("published", func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					i := 0
					for pb.Next() {
						id := i & (count - 1)
						i++
						got, err := pub.view.lookup(nativeKey(id))
						if err != nil || got != uint64(id+1) {
							b.Error(id, got, err)
							return
						}
					}
				})
			})
			b.Run("update", func(b *testing.B) {
				tx := v.transaction()
				defer tx.close()
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if err := tx.set(&tx.sb.ObjectRoot, nativeKey(i&(count-1)), uint64(i+count+1)); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

// Exercise the assembly primitives independently of page parsing and the
// equal-head suffix search. Signed comparisons must preserve unsigned order.
func TestCompactSIMD(t *testing.T) {
	if !useCompactSIMD {
		t.Skip("scalar build or CPU")
	}
	heads := emptyHeads
	for i := 0; i < headCount; i++ {
		// Leave room above the last head to exercise a rank of 112.
		diskOrder.PutUint16(heads[2*i:], uint16(i*65536/headCount)^0x8000)
	}
	for q, want := 0, 0; q <= 0xffff; q++ {
		for want < headCount && want*65536/headCount < q {
			want++
		}
		if got := compactRank(&heads, uint64(q)); got != want {
			t.Fatalf("rank(%#x) = %d, want %d", q, got, want)
		}
	}

	// Generate every exception mask. Alternate equal and descending pairs
	// at the signed zero boundary, including the last pair of the block.
	for mask := 0; mask <= 0xffff; mask++ {
		var block [34]byte
		var want uint32
		for i, word := 0, -4; i <= 16; i++ {
			diskOrder.PutUint16(block[2*i:], uint16(word))
			if mask&(1<<i) != 0 {
				want |= 1 << (2 * i)
				word -= i & 1
			} else {
				word++
			}
		}
		if got := adjacentExceptions(&block); got != want {
			t.Fatalf("exceptions(%x) = %#x, want %#x", block, got, want)
		}
	}
}
