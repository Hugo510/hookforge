package events

import (
	"sync"
	"time"
)

type CircuitBreaker struct {
	mu     sync.Mutex
	states map[string]circuitState
}

type circuitState struct {
	failures int
	until    time.Time
	probing  bool
}

func NewCircuitBreaker() *CircuitBreaker {
	return &CircuitBreaker{states: make(map[string]circuitState)}
}

// allow permits one probe after a cooldown; concurrent workers share the circuit.
func (b *CircuitBreaker) allow(id string, now time.Time) (bool, bool, time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.states[id]
	if s.until.IsZero() {
		return true, false, time.Time{}
	}
	if now.Before(s.until) {
		return false, false, s.until
	}
	if s.probing {
		return false, false, now.Add(time.Second)
	}
	s.probing = true
	b.states[id] = s
	return true, true, time.Time{}
}

func (b *CircuitBreaker) record(id string, probe, success bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.states[id]
	// Ignore completions of requests started before the circuit opened.
	if !probe && !s.until.IsZero() {
		return
	}
	if success {
		delete(b.states, id)
		return
	}
	s.failures++
	s.probing = false
	if probe || s.failures >= 3 {
		s.until = now.Add(30 * time.Second)
	}
	b.states[id] = s
}
