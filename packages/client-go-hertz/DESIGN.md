# Go Durable Streams Client Design - Hertz Implementation

## Overview

This document describes the design of the Go Durable Streams client using cloudwego/hertz as the HTTP client library. The implementation prioritizes production-readiness, correctness, and idiomatic Go patterns.

## Design Philosophy

1. **Google Cloud SDK Style API**: Idiomatic Go patterns (context, interfaces, errors)
2. **High Performance**: Leveraging hertz's optimized HTTP client
3. **Thread-Safe**: Safe for concurrent use from multiple goroutines
4. **Minimal Allocations**: Efficient memory usage
5. **Full Protocol Compliance**: Complete implementation of the Durable Streams Protocol

## Package Structure

```
packages/client-go-hertz/
├── go.mod                    # Module definition
├── go.sum                    # Dependencies
├── DESIGN.md                 # This document
├── PROTOCOL_SPEC.md          # Protocol specification
├── doc.go                    # Package documentation
├── client.go                 # Client type with hertz HTTP client
├── stream.go                 # Stream handle and operations
├── offset.go                 # Offset type and constants
├── errors.go                 # Error types and sentinels
├── options.go                # Functional options pattern
├── iterator.go               # ChunkIterator for byte streaming
├── json_iterator.go          # JSONBatchIterator[T] with generics
├── idempotent_producer.go    # Exactly-once producer
├── retry.go                  # Exponential backoff retry logic
├── internal/
│   └── sse/
│       └── parser.go         # SSE event parser
├── cmd/
│   └── conformance-adapter/
│       └── main.go           # Conformance test adapter
├── client_test.go            # Client unit tests
├── stream_test.go            # Stream operation tests
├── iterator_test.go          # Iterator tests
├── json_iterator_test.go     # JSON iterator tests
├── idempotent_producer_test.go # Producer tests
├── integration_test.go       # Integration tests
└── internal/
    └── sse/
        └── parser_test.go    # SSE parser tests
```

## Core Types

### Client

```go
type Client struct {
    hertzClient *client.Client  // cloudwego/hertz HTTP client
    baseURL     string
    retryPolicy RetryPolicy
}

func NewClient(opts ...ClientOption) *Client
func (c *Client) Stream(url string) *Stream
func (c *Client) IdempotentProducer(url, producerID string, config IdempotentProducerConfig) (*IdempotentProducer, error)
```

### Stream

Lightweight handle to a stream at a URL. No persistent connection.

```go
type Stream struct {
    url         string
    client      *Client
    contentType string  // cached
}

func (s *Stream) URL() string
func (s *Stream) Create(ctx context.Context, opts ...CreateOption) error
func (s *Stream) Append(ctx context.Context, data []byte, opts ...AppendOption) (*AppendResult, error)
func (s *Stream) AppendJSON(ctx context.Context, v any, opts ...AppendOption) (*AppendResult, error)
func (s *Stream) Delete(ctx context.Context, opts ...DeleteOption) error
func (s *Stream) Head(ctx context.Context, opts ...HeadOption) (*Metadata, error)
func (s *Stream) Read(ctx context.Context, opts ...ReadOption) *ChunkIterator
func (s *Stream) ReadJSON[T any](ctx context.Context, opts ...ReadOption) *JSONBatchIterator[T]
```

### Offset

```go
type Offset string

const (
    StartOffset Offset = "-1"
    NowOffset   Offset = "now"
)

func (o Offset) IsStart() bool
func (o Offset) IsNow() bool
func (o Offset) String() string
```

### ChunkIterator

```go
type Chunk struct {
    NextOffset Offset
    Data       []byte
    UpToDate   bool
    Cursor     string
    ETag       string
    StatusCode int
}

type ChunkIterator struct {
    // ... internal state
    Offset   Offset
    UpToDate bool
    Cursor   string
}

func (it *ChunkIterator) Next() (*Chunk, error)
func (it *ChunkIterator) Close() error
```

### JSONBatchIterator

Generic iterator for JSON streams:

```go
type Batch[T any] struct {
    Items      []T
    NextOffset Offset
    UpToDate   bool
    Cursor     string
}

type JSONBatchIterator[T any] struct {
    chunks   *ChunkIterator
    Offset   Offset
    UpToDate bool
    Cursor   string
}

func (it *JSONBatchIterator[T]) Next() (*Batch[T], error)
func (it *JSONBatchIterator[T]) Close() error
```

### IdempotentProducer

Kafka-style exactly-once producer:

```go
type IdempotentProducerConfig struct {
    Epoch         int
    AutoClaim     bool
    MaxBatchBytes int
    LingerMs      int
    MaxInFlight   int
    ContentType   string
    OnError       func(error)
}

type IdempotentProducer struct {
    // ... internal state
}

func (p *IdempotentProducer) Append(data any) error
func (p *IdempotentProducer) Flush(ctx context.Context) error
func (p *IdempotentProducer) Close() error
func (p *IdempotentProducer) Restart(ctx context.Context) error
func (p *IdempotentProducer) Epoch() int
func (p *IdempotentProducer) NextSeq() int
```

## Functional Options

```go
// Client options
WithHertzClient(*client.Client)
WithBaseURL(string)
WithRetryPolicy(RetryPolicy)

// Create options
WithContentType(string)
WithTTL(time.Duration)
WithExpiresAt(time.Time)
WithInitialData([]byte)
WithCreateHeaders(map[string]string)

// Append options
WithSeq(string)
WithIfMatch(string)
WithAppendHeaders(map[string]string)

// Read options
WithOffset(Offset)
WithLive(LiveMode)
WithCursor(string)
WithReadHeaders(map[string]string)
WithReadTimeout(time.Duration)
```

## Error Handling

Sentinel errors for common conditions:

```go
var (
    Done                   = errors.New("durablestreams: no more items")
    ErrStreamNotFound      = errors.New("durablestreams: stream not found")
    ErrStreamExists        = errors.New("durablestreams: stream exists with different config")
    ErrSeqConflict         = errors.New("durablestreams: sequence conflict")
    ErrOffsetGone          = errors.New("durablestreams: offset before retention")
    ErrRateLimited         = errors.New("durablestreams: rate limited")
    ErrContentTypeMismatch = errors.New("durablestreams: content type mismatch")
    ErrEmptyAppend         = errors.New("durablestreams: cannot append empty data")
    ErrAlreadyClosed       = errors.New("durablestreams: iterator already closed")
    ErrBadRequest          = errors.New("durablestreams: bad request")
    ErrProducerClosed      = errors.New("durablestreams: producer is closed")
    ErrStaleEpoch          = errors.New("durablestreams: producer epoch is stale")
    ErrSequenceGap         = errors.New("durablestreams: sequence gap detected")
)

type StreamError struct {
    Op         string
    URL        string
    StatusCode int
    Err        error
}
```

## Live Modes

```go
type LiveMode string

const (
    LiveModeNone     LiveMode = ""          // Catch-up only
    LiveModeLongPoll LiveMode = "long-poll" // HTTP long-poll
    LiveModeSSE      LiveMode = "sse"       // Server-Sent Events
    LiveModeAuto     LiveMode = "auto"      // Auto-select
)
```

## Hertz Integration

The implementation uses cloudwego/hertz's HTTP client for:

1. **Connection Pooling**: Automatic connection reuse
2. **HTTP/2 Support**: When available
3. **Streaming**: Efficient body streaming for SSE
4. **Timeouts**: Per-request timeout configuration
5. **Header Management**: Efficient header handling

### Key Differences from net/http

- Use `client.Client` instead of `http.Client`
- Different request/response APIs
- Native support for streaming responses
- Better performance for high-throughput scenarios

## Thread Safety

- `Client`: Safe for concurrent use
- `Stream`: Safe for concurrent use (stateless except cached content-type)
- `ChunkIterator`: NOT thread-safe (single reader)
- `JSONBatchIterator`: NOT thread-safe (single reader)
- `IdempotentProducer`: Thread-safe for Append calls

## Testing Strategy

1. **Unit Tests**: Each component in isolation
2. **Integration Tests**: Against real server
3. **Conformance Tests**: Protocol compliance via adapter
4. **Benchmark Tests**: Performance validation

Coverage target: >75%

## Dependencies

- `github.com/cloudwego/hertz` - HTTP client
- Standard library only for other functionality
