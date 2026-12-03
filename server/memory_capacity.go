// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
)

// Physical RAM is a stable sizing bound. RAM-volume creation still uses the
// independent MemAvailable probe; the two policies must never be conflated.
func physicalMemoryBytes() (uint64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	return parsePhysicalMemory(f)
}
func parsePhysicalMemory(r io.Reader) (uint64, error) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 || fields[0] != "MemTotal:" {
			continue
		}
		if len(fields) != 3 || fields[2] != "kB" {
			return 0, fmt.Errorf("invalid MemTotal")
		}
		n, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil || n == 0 || n > math.MaxUint64/1024 {
			return 0, fmt.Errorf("invalid MemTotal")
		}
		return n * 1024, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("MemTotal is unavailable")
}

const minimumWorkingMemory = uint64(16 << 20)
const defaultMemoryPercent = uint64(25)
const maximumMemoryPercent = uint64(50)

// percentageBytes avoids multiplying a potentially full-width physical size.
// Percent is validated before use and never exceeds100.
func percentageBytes(physical, percent uint64) uint64 {
	return physical/100*percent + physical%100*percent/100
}

func effectiveMemoryLimits(physical, configured uint64) (effective, connection uint64) {
	if configured > maximumMemoryPercent || physical/2 < minimumWorkingMemory {
		return 0, 0
	}
	if configured == 0 {
		configured = defaultMemoryPercent
	}
	effective = min(max(minimumWorkingMemory, percentageBytes(physical, configured)), physical/2)
	return effective, min(effective, physical/10)
}
