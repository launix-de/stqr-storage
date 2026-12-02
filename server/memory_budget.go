// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"fmt"
	"strconv"
	"sync"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

// Kept independently from node/config mutexes: accounting never calls storage,
// transport or persistence, and releasing a credit never acquires a node lock.
type memoryBudgetState struct {
	mu                   sync.Mutex
	pool                 *memorybudget.Pool
	physical, configured uint64
	probe                func() (uint64, error) // isolated deterministic capacity tests
}

func (m *memoryBudgetState) configure(configured uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.configureLocked(configured)
}
func (m *memoryBudgetState) configureLocked(configured uint64) error {
	if m.physical == 0 {
		probe := m.probe
		if probe == nil {
			probe = physicalMemoryBytes
		}
		physical, err := probe()
		if err == nil && physical == 0 {
			err = fmt.Errorf("physical RAM is unavailable")
		}
		if err != nil {
			// Fail closed even in zero-value fixtures or an early policy apply.
			// Startup still returns the probe error to its caller.
			m.configured = configured
			if m.pool == nil {
				m.pool = memorybudget.New(0)
			} else {
				m.pool.SetLimit(0)
			}
			return err
		}
		m.physical = physical
	}
	m.configured = configured
	effective, _ := effectiveMemoryLimits(m.physical, configured)
	if effective == 0 {
		if m.pool == nil {
			m.pool = memorybudget.New(0)
		} else {
			m.pool.SetLimit(0)
		}
		if configured > maximumMemoryPercent {
			return fmt.Errorf("maxram must be at most 50 percent")
		}
		return fmt.Errorf("physical RAM must be at least 32 MiB for the 16 MiB working-memory minimum")
	}
	if m.pool == nil {
		m.pool = memorybudget.New(effective)
	} else {
		m.pool.SetLimit(effective)
	}
	return nil
}

// initMemoryBudget resolves bootstrap YAML only before a committed cluster view
// exists. A committed policy, including its automatic zero value, wins on join
// and restart. Call during startup before admitting any storage requests.
func (s *Server) initMemoryBudget() error {
	s.mu.RLock()
	configured := s.cfg.MaxRAMPercent
	s.mu.RUnlock()
	if view := s.currentSystem.Load(); view != nil {
		configured = view.manifest.MaxRAMPercent
	}
	return s.memory.configure(configured)
}

// applyMemoryPolicy receives an already committed cluster setting. It never
// persists or confirms user data; a lower cap retains all existing credits.
func (s *Server) applyMemoryPolicy(configured uint64) { _ = s.memory.configure(configured) }
func (s *Server) memoryLimits() (physical, effective, connection uint64) {
	m := &s.memory
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pool == nil {
		_ = m.configureLocked(0)
	}
	effective, connection = effectiveMemoryLimits(m.physical, m.configured)
	return m.physical, effective, connection
}
func (s *Server) memoryBudgetPool() *memorybudget.Pool {
	s.memoryLimits()
	s.memory.mu.Lock()
	defer s.memory.mu.Unlock()
	return s.memory.pool
}

// Configured is a percentage; the other decimal strings preserve exact byte
// counts through JSON/JavaScript. The minimum applies to effective node bytes.
func (s *Server) memoryBudgetView() map[string]string {
	m := &s.memory
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pool == nil {
		_ = m.configureLocked(0)
	}
	physical, configured := m.physical, m.configured
	effective, connection := effectiveMemoryLimits(physical, configured)
	var used uint64
	if m.pool != nil {
		used, _ = m.pool.Usage()
	}
	return map[string]string{"configured": strconv.FormatUint(configured, 10), "effective": strconv.FormatUint(effective, 10), "used": strconv.FormatUint(used, 10), "physical": strconv.FormatUint(physical, 10), "maximum": strconv.FormatUint(physical/2, 10), "connection": strconv.FormatUint(connection, 10), "minimum": strconv.FormatUint(minimumWorkingMemory, 10), "percent_maximum": strconv.FormatUint(maximumMemoryPercent, 10)}
}
