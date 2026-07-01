package ratelimit

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

const RateLimiterAllowFullMethod = "/ratelimiter.v1.RateLimiter/Allow"

type AllowRequest struct {
	RequestID string `json:"request_id"`
	TenantID  string `json:"tenant_id"`
	Route     string `json:"route"`
	Method    string `json:"method"`
	Cost      int64  `json:"cost"`
}

type AllowResponse struct {
	RequestID    string `json:"request_id"`
	Allowed      bool   `json:"allowed"`
	Limit        int64  `json:"limit"`
	Remaining    int64  `json:"remaining"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Reason       string `json:"reason"`
	Algorithm    string `json:"algorithm"`
}

type RateLimiterClient interface {
	Allow(ctx context.Context, in *AllowRequest, opts ...grpc.CallOption) (*AllowResponse, error)
}

type rateLimiterClient struct {
	cc grpc.ClientConnInterface
}

func NewRateLimiterClient(cc grpc.ClientConnInterface) RateLimiterClient {
	return &rateLimiterClient{cc: cc}
}

func (c *rateLimiterClient) Allow(ctx context.Context, in *AllowRequest, opts ...grpc.CallOption) (*AllowResponse, error) {
	out := new(AllowResponse)
	opts = append(opts, grpc.CallContentSubtype("json"))
	err := c.cc.Invoke(ctx, RateLimiterAllowFullMethod, in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

type RateLimiterServer interface {
	Allow(context.Context, *AllowRequest) (*AllowResponse, error)
}

func RegisterRateLimiterServer(registrar grpc.ServiceRegistrar, server RateLimiterServer) {
	registrar.RegisterService(&RateLimiterServiceDesc, server)
}

var RateLimiterServiceDesc = grpc.ServiceDesc{
	ServiceName: "ratelimiter.v1.RateLimiter",
	HandlerType: (*RateLimiterServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Allow",
			Handler:    allowHandler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "proto/ratelimiter/v1/ratelimiter.proto",
}

func allowHandler(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(AllowRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return server.(RateLimiterServer).Allow(ctx, request)
	}
	info := &grpc.UnaryServerInfo{
		Server:     server,
		FullMethod: RateLimiterAllowFullMethod,
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return server.(RateLimiterServer).Allow(ctx, req.(*AllowRequest))
	}
	return interceptor(ctx, request, info, handler)
}

type jsonCodec struct{}

func (jsonCodec) Name() string {
	return "json"
}

func (jsonCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

func (jsonCodec) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func init() {
	encoding.RegisterCodec(jsonCodec{})
}
