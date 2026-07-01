package resilience

import (
	"testing"
	"time"
)

func TestBreakerOpensAndRecovers(t *testing.T) {
	breaker := NewBreaker(2, 5*time.Millisecond)

	if !breaker.Allow() {
		t.Fatal("closed breaker should allow traffic")
	}
	breaker.Failure()
	breaker.Failure()
	if breaker.Allow() {
		t.Fatal("open breaker should reject before cooldown")
	}

	time.Sleep(8 * time.Millisecond)
	if !breaker.Allow() {
		t.Fatal("half-open breaker should allow one probe")
	}
	if breaker.Allow() {
		t.Fatal("half-open breaker should only allow one probe")
	}

	breaker.Success()
	if breaker.State() != StateClosed {
		t.Fatalf("expected closed breaker, got %s", breaker.State())
	}
}
