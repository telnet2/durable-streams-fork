package durablestreams

import (
	"context"
	"strings"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// Client is a durable streams client using cloudwego/hertz.
// It is safe for concurrent use.
//
// The client uses hertz's optimized HTTP client with:
//   - Connection pooling
//   - HTTP/2 support (when available)
//   - Reasonable timeouts
//   - Keep-alive for connection reuse
type Client struct {
	hertzClient *client.Client
	baseURL     string
	retryPolicy RetryPolicy
}

// NewClient creates a new durable streams client.
//
// Example:
//
//	client := durablestreams.NewClient()
//	stream := client.Stream("https://example.com/streams/my-stream")
func NewClient(opts ...ClientOption) *Client {
	cfg := &clientConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	// Use provided hertz client or create a new one
	hertzClient := cfg.hertzClient
	if hertzClient == nil {
		var err error
		hertzClient, err = client.NewClient(
			client.WithDialTimeout(30*time.Second),
			client.WithMaxConnsPerHost(10),
			client.WithMaxIdleConnDuration(90*time.Second),
			client.WithKeepAlive(true),
		)
		if err != nil {
			// If we can't create a client, create a basic one
			hertzClient, _ = client.NewClient()
		}
	}

	// Default retry policy
	retryPolicy := DefaultRetryPolicy()
	if cfg.retryPolicy != nil {
		retryPolicy = *cfg.retryPolicy
	}

	return &Client{
		hertzClient: hertzClient,
		baseURL:     strings.TrimSuffix(cfg.baseURL, "/"),
		retryPolicy: retryPolicy,
	}
}

// Stream returns a handle to a stream at the given URL.
// No network request is made until an operation is called.
//
// The url can be:
//   - A full URL: "https://example.com/streams/my-stream"
//   - A path (if baseURL was set): "/streams/my-stream"
func (c *Client) Stream(url string) *Stream {
	// If url doesn't start with http and we have a baseURL, prepend it
	fullURL := url
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		if c.baseURL != "" {
			fullURL = c.baseURL + url
		}
	}

	return &Stream{
		url:    fullURL,
		client: c,
	}
}

// HertzClient returns the underlying hertz HTTP client.
// This can be useful for advanced configuration or testing.
func (c *Client) HertzClient() *client.Client {
	return c.hertzClient
}

// doRequest performs an HTTP request using the hertz client.
func (c *Client) doRequest(ctx context.Context, method, url string, body []byte, headers map[string]string) (*protocol.Response, error) {
	req := &protocol.Request{}
	resp := &protocol.Response{}

	req.SetMethod(method)
	req.SetRequestURI(url)

	if body != nil {
		req.SetBody(body)
	}

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	err := c.hertzClient.Do(ctx, req, resp)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

// doRequestWithRetry performs an HTTP request with retry logic for transient errors.
func (c *Client) doRequestWithRetry(ctx context.Context, method, url string, body []byte, headers map[string]string) (*protocol.Response, error) {
	var lastErr error
	var lastResp *protocol.Response

	for attempt := 0; attempt <= c.retryPolicy.MaxRetries; attempt++ {
		resp, err := c.doRequest(ctx, method, url, body, headers)
		if err != nil {
			lastErr = err
			// Network errors are retryable
			if attempt < c.retryPolicy.MaxRetries {
				delay := calculateBackoff(attempt, c.retryPolicy)
				if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			return nil, err
		}

		lastResp = resp

		// Check if we should retry based on status code
		if shouldRetry(resp.StatusCode(), attempt, c.retryPolicy) {
			delay := calculateBackoff(attempt, c.retryPolicy)
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}

		return resp, nil
	}

	if lastResp != nil {
		return lastResp, nil
	}
	return nil, lastErr
}

// Protocol header names
const (
	headerContentType    = "Content-Type"
	headerStreamOffset   = "Stream-Next-Offset"
	headerStreamCursor   = "Stream-Cursor"
	headerStreamUpToDate = "Stream-Up-To-Date"
	headerStreamSeq      = "Stream-Seq"
	headerStreamTTL      = "Stream-TTL"
	headerStreamExpires  = "Stream-Expires-At"
	headerETag           = "ETag"
	headerIfMatch        = "If-Match"

	// Producer headers
	headerProducerID          = "Producer-Id"
	headerProducerEpoch       = "Producer-Epoch"
	headerProducerSeq         = "Producer-Seq"
	headerProducerExpectedSeq = "Producer-Expected-Seq"
	headerProducerReceivedSeq = "Producer-Received-Seq"
)

// HTTP status codes
const (
	StatusOK           = consts.StatusOK
	StatusCreated      = consts.StatusCreated
	StatusNoContent    = consts.StatusNoContent
	StatusNotModified  = consts.StatusNotModified
	StatusBadRequest   = consts.StatusBadRequest
	StatusForbidden    = consts.StatusForbidden
	StatusNotFound     = consts.StatusNotFound
	StatusConflict     = consts.StatusConflict
	StatusGone         = 410
	StatusTooMany      = 429
)
