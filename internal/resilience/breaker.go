package resilience

import (
	"errors"
	"sync/atomic"
	"time"
)

var ErrCircuitOpen = errors.New("circuit breaker is open")

type State int32

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

type Breaker struct {
	threshold uint64
	cooldown  time.Duration

	state    atomic.Int32
	failures atomic.Uint64
	openedAt atomic.Int64
	probe    atomic.Bool
}

func NewBreaker(threshold uint64, cooldown time.Duration) *Breaker {
	if threshold == 0 {
		threshold = 3
	}
	if cooldown <= 0 {
		cooldown = time.Second
	}
	b := &Breaker{threshold: threshold, cooldown: cooldown}
	b.state.Store(int32(StateClosed))
	return b
}

func (b *Breaker) Allow() bool {
	switch State(b.state.Load()) {
	case StateClosed:
		return true
	case StateOpen:
		if time.Since(time.Unix(0, b.openedAt.Load())) < b.cooldown {
			return false
		}
		if b.state.CompareAndSwap(int32(StateOpen), int32(StateHalfOpen)) {
			b.probe.Store(false)
		}
		return b.probe.CompareAndSwap(false, true)
	case StateHalfOpen:
		return b.probe.CompareAndSwap(false, true)
	default:
		return false
	}
}

func (b *Breaker) Success() {
	b.failures.Store(0)
	b.probe.Store(false)
	b.state.Store(int32(StateClosed))
}

func (b *Breaker) Failure() {
	if State(b.state.Load()) == StateHalfOpen {
		b.open()
		return
	}
	if b.failures.Add(1) >= b.threshold {
		b.open()
	}
}

func (b *Breaker) State() State {
	return State(b.state.Load())
}

func (b *Breaker) open() {
	b.openedAt.Store(time.Now().UnixNano())
	b.probe.Store(false)
	b.state.Store(int32(StateOpen))
}
