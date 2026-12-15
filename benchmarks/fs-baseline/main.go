// Linux guest workload for the four filesystem mounts.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	block      = 4096
	smallFiles = 32
	chunk      = 128 << 10
	size       = 8 << 20
	seed       = 350
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type cpu struct{ busy, total uint64 }

func sample() cpu {
	b, err := os.ReadFile("/proc/stat")
	check(err)
	var user, nice, sys, idle, wait, irq, soft, steal uint64
	_, err = fmt.Sscanf(string(b), "cpu %d %d %d %d %d %d %d %d", &user, &nice, &sys, &idle, &wait, &irq, &soft, &steal)
	check(err)
	busy := user + nice + sys + irq + soft
	return cpu{busy, busy + idle + wait + steal}
}

// The guest has exactly one KSTQR mount. Read counters outside timing.
func counters() map[string]uint64 {
	b, err := os.ReadFile("/proc/self/mountstats")
	check(err)
	for _, line := range strings.Split(string(b), "\n") {
		_, stats, found := strings.Cut(line, "\tstqr: ")
		if !found {
			continue
		}
		values := make(map[string]uint64)
		for _, field := range strings.Fields(stats) {
			name, value, _ := strings.Cut(field, "=")
			v, err := strconv.ParseUint(value, 10, 64)
			check(err)
			values[name] = v
		}
		return values
	}
	panic("missing KSTQR counters: " + string(b))
}

func measure(backend, name string, nbytes, cycle int, op func(int)) {
	for i := 0; i < cycle; i++ {
		op(i)
	}
	times := make([]int64, 0, 65536)
	runtime.GC()
	var initial map[string]uint64
	if backend == "kstqr" {
		initial = counters()
	}
	before := sample()
	start := time.Now()
	for i := 0; ; i++ {
		t := time.Now()
		op(i)
		times = append(times, time.Since(t).Nanoseconds())
		if (i+1)%cycle == 0 && i >= 99 && time.Since(start) >= 500*time.Millisecond {
			break
		}
	}
	elapsed := time.Since(start).Seconds()
	after := sample()
	if initial != nil {
		final := counters()
		for key, v := range initial {
			initial[key] = final[key] - v
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	n := len(times)
	pct := func(p int) int64 { return times[(n*p-1)/100] }
	rate := float64(n) / elapsed
	durability := "read only"
	if name == "write_fsync" {
		durability = "one file fsync per overwrite"
	}
	row := map[string]any{
		"backend": backend, "workload": name, "cache": "warm", "warmup_ops": cycle, "durability": durability,
		"workers": 1, "queue_depth": 1, "bytes_per_op": nbytes, "ops": n, "seconds": elapsed,
		"ops_s": rate, "MiB_s": rate * float64(nbytes) / (1 << 20),
		"guest_cpu_pct": 100 * float64(after.busy-before.busy) / float64(after.total-before.total),
		"latency_ns":    map[string]int64{"p50": pct(50), "p95": pct(95), "p99": pct(99), "max": times[n-1]},
	}
	if initial != nil {
		row["kstqr_delta"] = initial
	}
	b, err := json.Marshal(row)
	check(err)
	fmt.Printf("RESULT %s\n", b)
}

func seedFile(path string, data []byte) *os.File {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	check(err)
	_, err = f.Write(data)
	check(err)
	check(f.Sync())
	return f
}

func run(backend string, data []byte, order []int, metadata bool) {
	dir, err := os.MkdirTemp("/"+backend, "baseline-")
	check(err)
	paths := make([]string, smallFiles)
	for i := range paths {
		paths[i] = fmt.Sprintf("%s/%02d", dir, i)
		check(seedFile(paths[i], data[i*block:(i+1)*block]).Close())
	}
	var big *os.File
	if !metadata {
		big = seedFile(dir+"/large", data)
	}
	buf := make([]byte, chunk)
	measure(backend, "stat", 0, smallFiles, func(i int) {
		st, err := os.Stat(paths[i%smallFiles])
		check(err)
		if st.Size() != block {
			panic("wrong file size")
		}
	})
	if metadata {
		measure(backend, "open_close", 0, smallFiles, func(i int) {
			file, err := os.Open(paths[i%smallFiles])
			check(err)
			check(file.Close())
		})
		measure(backend, "missing_stat", 0, smallFiles, func(i int) {
			if _, err := os.Stat(paths[i%smallFiles] + ".missing"); !os.IsNotExist(err) {
				panic(fmt.Sprintf("missing probe returned %v", err))
			}
		})
		return
	}
	measure(backend, "open_read_close", block, smallFiles, func(i int) {
		j := i % smallFiles
		f, err := os.Open(paths[j])
		check(err)
		_, err = f.ReadAt(buf[:block], 0)
		check(err)
		check(f.Close())
		if !bytes.Equal(buf[:block], data[j*block:(j+1)*block]) {
			panic("small file mismatch")
		}
	})
	read := func(off, n int) {
		_, err := big.ReadAt(buf[:n], int64(off))
		check(err)
		if !bytes.Equal(buf[:n], data[off:off+n]) {
			panic("large file mismatch")
		}
	}
	measure(backend, "sequential_read", chunk, size/chunk, func(i int) { read(i%(size/chunk)*chunk, chunk) })
	measure(backend, "random_read", block, len(order), func(i int) { read(order[i%len(order)]*block, block) })
	check(big.Close())
	f := seedFile(dir+"/sync", data[:block])
	measure(backend, "write_fsync", block, 2, func(i int) {
		j := (i%2 + 1) * block
		_, err := f.WriteAt(data[j:j+block], 0)
		check(err)
		check(f.Sync())
	})
	check(f.Close())
	got, err := os.ReadFile(dir + "/sync")
	check(err)
	if !bytes.Equal(got, data[2*block:3*block]) {
		panic("sync file mismatch")
	}
}

func main() {
	rng := rand.New(rand.NewSource(seed))
	data := make([]byte, size)
	_, err := rng.Read(data)
	check(err)
	order := rng.Perm(size / block)
	fmt.Printf("dataset sha256=%x\n", sha256.Sum256(data))
	for _, name := range []string{"ext4", "nfs", "fuse", "kstqr"} {
		run(name, data, order, len(os.Args) == 2 && os.Args[1] == "--metadata")
	}
}
