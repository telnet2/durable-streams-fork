package durablestreams

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStreamError_Error(t *testing.T) {
	tests := []struct {
		name       string
		err        *StreamError
		wantSubstr string
	}{
		{
			name: "with status code",
			err: &StreamError{
				Op:         "read",
				URL:        "http://example.com/stream",
				StatusCode: 404,
				Err:        ErrStreamNotFound,
			},
			wantSubstr: "status 404",
		},
		{
			name: "without status code",
			err: &StreamError{
				Op:  "create",
				URL: "http://example.com/stream",
				Err: errors.New("connection refused"),
			},
			wantSubstr: "connection refused",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, tt.err.Error(), tt.wantSubstr)
		})
	}
}

func TestStreamError_Unwrap(t *testing.T) {
	innerErr := ErrStreamNotFound
	err := &StreamError{
		Op:         "read",
		URL:        "http://example.com/stream",
		StatusCode: 404,
		Err:        innerErr,
	}

	assert.True(t, errors.Is(err, ErrStreamNotFound))
	assert.Equal(t, innerErr, err.Unwrap())
}

func TestErrorFromStatus(t *testing.T) {
	tests := []struct {
		status int
		want   error
	}{
		{400, ErrBadRequest},
		{404, ErrStreamNotFound},
		{409, ErrStreamExists},
		{410, ErrOffsetGone},
		{429, ErrRateLimited},
	}

	for _, tt := range tests {
		t.Run(tt.want.Error(), func(t *testing.T) {
			assert.Equal(t, tt.want, errorFromStatus(tt.status))
		})
	}
}

func TestStaleEpochError(t *testing.T) {
	err := &StaleEpochError{CurrentEpoch: 5}

	assert.Contains(t, err.Error(), "epoch 5")
	assert.True(t, errors.Is(err, ErrStaleEpoch))
}

func TestSequenceGapError(t *testing.T) {
	err := &SequenceGapError{ExpectedSeq: 3, ReceivedSeq: 5}

	assert.Contains(t, err.Error(), "expected 3")
	assert.Contains(t, err.Error(), "received 5")
	assert.True(t, errors.Is(err, ErrSequenceGap))
}

func TestSentinelErrors(t *testing.T) {
	// Ensure sentinel errors are distinct
	sentinels := []error{
		Done,
		ErrStreamNotFound,
		ErrStreamExists,
		ErrSeqConflict,
		ErrOffsetGone,
		ErrRateLimited,
		ErrContentTypeMismatch,
		ErrEmptyAppend,
		ErrAlreadyClosed,
		ErrBadRequest,
		ErrProducerClosed,
		ErrStaleEpoch,
		ErrSequenceGap,
	}

	for i, err1 := range sentinels {
		for j, err2 := range sentinels {
			if i != j {
				assert.NotEqual(t, err1, err2, "sentinel errors should be distinct")
			}
		}
	}
}

func TestNewStreamError(t *testing.T) {
	err := newStreamError("append", "http://example.com/stream", 500, ErrBadRequest)

	var streamErr *StreamError
	assert.True(t, errors.As(err, &streamErr))
	assert.Equal(t, "append", streamErr.Op)
	assert.Equal(t, "http://example.com/stream", streamErr.URL)
	assert.Equal(t, 500, streamErr.StatusCode)
	assert.Equal(t, ErrBadRequest, streamErr.Err)
}

func TestErrorFromStatus_UnknownCode(t *testing.T) {
	// Unknown status codes should return a generic error
	err := errorFromStatus(418) // I'm a teapot
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "418")
}

func TestStreamError_ErrorMessage(t *testing.T) {
	tests := []struct {
		name     string
		err      *StreamError
		contains []string
	}{
		{
			name: "with all fields",
			err: &StreamError{
				Op:         "read",
				URL:        "http://example.com/stream",
				StatusCode: 404,
				Err:        ErrStreamNotFound,
			},
			contains: []string{"read", "http://example.com/stream", "404", "stream not found"},
		},
		{
			name: "without status code",
			err: &StreamError{
				Op:         "create",
				URL:        "http://example.com/stream",
				StatusCode: 0,
				Err:        errors.New("network error"),
			},
			contains: []string{"create", "http://example.com/stream", "network error"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errMsg := tt.err.Error()
			for _, substr := range tt.contains {
				assert.Contains(t, errMsg, substr)
			}
		})
	}
}
