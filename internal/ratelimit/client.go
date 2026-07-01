package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/resilience"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type ClientOptions struct {
	Endpoints  []string
	Timeout    time.Duration
	HedgeDelay time.Duration
	Retries    int
	FailOpen   bool
}

type ResilientClient struct {
	clients []RateLimiterClient
	conns   []*grpc.ClientConn

	timeout    time.Duration
	hedgeDelay time.Duration
	retries    int
	failOpen   bool
	next       atomic.Uint64
	breaker    *resilience.Breaker
}

type callResult struct {
	response *AllowResponse
	err      error
}

func NewResilientClient(ctx context.Context, options ClientOptions) (*ResilientClient, error) {
	if len(options.Endpoints) == 0 {
		return nil, errors.New("at least one rate limiter endpoint is required")
	}
	if options.Timeout <= 0 {
		options.Timeout = 35 * time.Millisecond
	}
	if options.HedgeDelay <= 0 {
		options.HedgeDelay = 4 * time.Millisecond
	}
	if options.Retries < 0 {
		options.Retries = 0
	}

	client := &ResilientClient{
		timeout:    options.Timeout,
		hedgeDelay: options.HedgeDelay,
		retries:    options.Retries,
		failOpen:   options.FailOpen,
		breaker:    resilience.NewBreaker(4, 750*time.Millisecond),
	}

	for _, endpoint := range options.Endpoints {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		conn, err := grpc.DialContext(
			dialCtx,
			endpoint,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
			grpc.WithDefaultCallOptions(grpc.CallContentSubtype("json")),
		)
		cancel()
		if err != nil {
			client.Close()
			return nil, fmt.Errorf("dial rate limiter %s: %w", endpoint, err)
		}
		client.conns = append(client.conns, conn)
		client.clients = append(client.clients, NewRateLimiterClient(conn))
	}

	return client, nil
}

func (c *ResilientClient) Allow(ctx context.Context, request *AllowRequest) (*AllowResponse, error) {
	if !c.breaker.Allow() {
		if c.failOpen {
			return failOpenResponse(request, "circuit_open_fail_open"), nil
		}
		return nil, resilience.ErrCircuitOpen
	}

	var lastErr error
	for attempt := 0; attempt <= c.retries; attempt++ {
		response, err := c.invokeHedged(ctx, request)
		if err == nil {
			c.breaker.Success()
			return response, nil
		}
		lastErr = err
		if attempt < c.retries {
			time.Sleep(time.Duration(attempt+1) * 3 * time.Millisecond)
		}
	}

	c.breaker.Failure()
	if c.failOpen {
		return failOpenResponse(request, "limiter_unavailable_fail_open"), nil
	}
	return nil, lastErr
}

func (c *ResilientClient) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

func (c *ResilientClient) invokeHedged(ctx context.Context, request *AllowRequest) (*AllowResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	results := make(chan callResult, 2)
	first := c.pickIndex()
	launched := 1
	go c.invoke(callCtx, first, request, results)

	timer := time.NewTimer(c.hedgeDelay)
	defer timer.Stop()

	var lastErr error
	for received := 0; received < launched; {
		select {
		case out := <-results:
			received++
			if out.err == nil {
				return out.response, nil
			}
			lastErr = out.err
		case <-timer.C:
			if len(c.clients) > 1 && launched == 1 {
				second := (first + 1) % len(c.clients)
				launched++
				go c.invoke(callCtx, second, request, results)
			}
		case <-callCtx.Done():
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, callCtx.Err()
		}
	}
	if lastErr == nil {
		lastErr = errors.New("rate limiter call failed")
	}
	return nil, lastErr
}

func (c *ResilientClient) invoke(ctx context.Context, index int, request *AllowRequest, results chan<- callResult) {
	response, err := c.clients[index].Allow(ctx, request)
	select {
	case results <- callResult{response: response, err: err}:
	case <-ctx.Done():
	}
}

func (c *ResilientClient) pickIndex() int {
	return int(c.next.Add(1) % uint64(len(c.clients)))
}

func failOpenResponse(request *AllowRequest, reason string) *AllowResponse {
	return &AllowResponse{
		RequestID:    requestID(request),
		Allowed:      true,
		Limit:        -1,
		Remaining:    -1,
		RetryAfterMS: 0,
		Reason:       reason,
		Algorithm:    "fail_open",
	}
}
