package durablestreams

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// IdempotentAppendResult contains the result of an idempotent append.
type IdempotentAppendResult struct {
	// Offset is the stream offset after append (empty for duplicates).
	Offset Offset

	// Duplicate is true if this was a duplicate (204 response).
	Duplicate bool
}

// pendingEntry represents a message waiting to be sent.
type pendingEntry struct {
	data     []byte
	jsonData json.RawMessage
	result   chan idempotentResult
}

type idempotentResult struct {
	result IdempotentAppendResult
	err    error
}

// IdempotentProducerConfig configures an idempotent producer.
type IdempotentProducerConfig struct {
	// Epoch is the starting epoch (default 0).
	Epoch int

	// AutoClaim enables automatic epoch claiming on 403.
	AutoClaim bool

	// MaxBatchBytes is the maximum batch size before sending (default 1MB).
	MaxBatchBytes int

	// LingerMs is the maximum time to wait before sending a batch (default 5ms).
	LingerMs int

	// MaxInFlight is the maximum concurrent batches (default 5).
	MaxInFlight int

	// ContentType is the content type for appends (default "application/octet-stream").
	ContentType string

	// OnError is called when a batch fails.
	// If nil, errors are silently discarded (fire-and-forget).
	OnError func(error)
}

// DefaultIdempotentProducerConfig returns the default configuration.
func DefaultIdempotentProducerConfig() IdempotentProducerConfig {
	return IdempotentProducerConfig{
		Epoch:         0,
		AutoClaim:     false,
		MaxBatchBytes: 1024 * 1024,
		LingerMs:      5,
		MaxInFlight:   5,
		ContentType:   "application/octet-stream",
	}
}

// seqState tracks completion state for a sequence (for 409 retry coordination).
type seqState struct {
	resolved bool
	err      error
	waiters  []chan error
}

// IdempotentProducer provides exactly-once write semantics using Kafka-style
// producer IDs, epochs, and sequence numbers.
//
// Features:
//   - Fire-and-forget: Append returns immediately, batches in background
//   - Exactly-once: Server deduplicates using (producerId, epoch, seq)
//   - Batching: Multiple appends batched into single HTTP request
//   - Pipelining: Up to MaxInFlight concurrent batches
//   - Zombie fencing: Stale producers rejected via epoch validation
//
// Example:
//
//	producer, err := client.IdempotentProducer(streamURL, "order-service-1", IdempotentProducerConfig{
//	    Epoch:     0,
//	    AutoClaim: true,
//	})
//	defer producer.Close()
//
//	// Fire-and-forget writes
//	producer.Append([]byte("message 1"))
//	producer.Append([]byte("message 2"))
//
//	// Ensure all messages are delivered
//	err = producer.Flush(ctx)
type IdempotentProducer struct {
	url        string
	producerID string
	client     *Client
	config     IdempotentProducerConfig

	mu       sync.Mutex
	epoch    int
	nextSeq  int
	closed   bool
	closedCh chan struct{}

	// Batching state
	pendingBatch []pendingEntry
	batchBytes   int
	lingerTimer  *time.Timer

	// Pipelining state
	inFlight   int
	inFlightWg sync.WaitGroup

	// When autoClaim is enabled, epoch is not yet known until first batch completes
	// We block pipelining until then to avoid racing with the claim
	epochClaimed bool

	// Track sequence completions for 409 retry coordination
	// When HTTP requests arrive out of order, we get 409 errors.
	// Maps epoch -> (seq -> *seqState)
	seqStateMu sync.Mutex
	seqState   map[int]map[int]*seqState
}

// IdempotentProducer creates a new idempotent producer for a stream.
//
// Note: Unlike some Go APIs that use 0 to mean "use default", this function
// applies defaults BEFORE validation. If you want to use defaults, simply
// don't set the field (leave it as zero).
func (c *Client) IdempotentProducer(url, producerID string, config IdempotentProducerConfig) (*IdempotentProducer, error) {
	// Apply defaults for zero values FIRST
	if config.MaxBatchBytes == 0 {
		config.MaxBatchBytes = 1024 * 1024
	}
	if config.LingerMs == 0 {
		config.LingerMs = 5
	}
	if config.MaxInFlight == 0 {
		config.MaxInFlight = 5
	}
	if config.ContentType == "" {
		config.ContentType = "application/octet-stream"
	}

	// Validate inputs (negative values are always invalid)
	if config.Epoch < 0 {
		return nil, fmt.Errorf("epoch must be >= 0")
	}
	if config.MaxBatchBytes < 0 {
		return nil, fmt.Errorf("maxBatchBytes must be > 0")
	}
	if config.MaxInFlight < 0 {
		return nil, fmt.Errorf("maxInFlight must be > 0")
	}
	if config.LingerMs < 0 {
		return nil, fmt.Errorf("lingerMs must be >= 0")
	}

	return &IdempotentProducer{
		url:          url,
		producerID:   producerID,
		client:       c,
		config:       config,
		epoch:        config.Epoch,
		closedCh:     make(chan struct{}),
		seqState:     make(map[int]map[int]*seqState),
		epochClaimed: !config.AutoClaim, // When autoClaim, epoch not known until first batch
	}, nil
}

// Epoch returns the current epoch.
func (p *IdempotentProducer) Epoch() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch
}

// NextSeq returns the next sequence number to be assigned.
func (p *IdempotentProducer) NextSeq() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nextSeq
}

// PendingCount returns the number of messages in the pending batch.
func (p *IdempotentProducer) PendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pendingBatch)
}

// InFlightCount returns the number of batches currently in flight.
func (p *IdempotentProducer) InFlightCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inFlight
}

// Append adds data to the stream with exactly-once semantics.
// The message is batched and sent when:
//   - MaxBatchBytes is reached
//   - LingerMs elapses
//   - Flush is called
//
// This is fire-and-forget: returns immediately after adding to the batch.
// Errors are reported via OnError callback if configured. Use Flush to
// wait for all pending messages to be sent.
//
// For JSON streams, pass native Go values (maps, slices, structs, etc.)
// which will be serialized internally. For byte streams, pass []byte or string.
//
// Returns ErrProducerClosed if the producer is closed.
func (p *IdempotentProducer) Append(data any) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrProducerClosed
	}

	isJSON := normalizeContentType(p.config.ContentType) == "application/json"
	var dataBytes []byte
	var jsonData json.RawMessage

	if isJSON {
		// For JSON mode: accept native objects, serialize internally
		jsonBytes, err := json.Marshal(data)
		if err != nil {
			p.mu.Unlock()
			return newStreamError("append", p.url, 0, fmt.Errorf("json marshal: %w", err))
		}
		dataBytes = jsonBytes
		jsonData = json.RawMessage(jsonBytes)
	} else {
		// For byte mode: require []byte or string
		switch v := data.(type) {
		case []byte:
			dataBytes = v
		case string:
			dataBytes = []byte(v)
		default:
			p.mu.Unlock()
			return newStreamError("append", p.url, 0, fmt.Errorf("non-JSON streams require []byte or string, got %T", data))
		}
	}

	// Add to pending batch (no result channel needed for async)
	entry := pendingEntry{
		data:     dataBytes,
		jsonData: jsonData,
		result:   nil, // nil signals fire-and-forget
	}
	p.pendingBatch = append(p.pendingBatch, entry)
	p.batchBytes += len(dataBytes)

	// Check if batch should be sent immediately
	shouldSend := p.batchBytes >= p.config.MaxBatchBytes
	shouldStartTimer := !shouldSend && p.lingerTimer == nil

	if shouldSend {
		p.sendCurrentBatchLocked()
	} else if shouldStartTimer {
		p.lingerTimer = time.AfterFunc(time.Duration(p.config.LingerMs)*time.Millisecond, func() {
			p.mu.Lock()
			p.lingerTimer = nil
			if len(p.pendingBatch) > 0 {
				p.sendCurrentBatchLocked()
			}
			p.mu.Unlock()
		})
	}
	p.mu.Unlock()

	return nil
}

// Flush sends any pending batch and waits for all in-flight batches to complete.
func (p *IdempotentProducer) Flush(ctx context.Context) error {
	for {
		p.mu.Lock()

		// Cancel linger timer
		if p.lingerTimer != nil {
			p.lingerTimer.Stop()
			p.lingerTimer = nil
		}

		// Send any pending batch
		if len(p.pendingBatch) > 0 {
			p.sendCurrentBatchLocked()
		}

		// Check if we're done (nothing pending and nothing in flight)
		hasPending := len(p.pendingBatch) > 0
		hasInFlight := p.inFlight > 0
		p.mu.Unlock()

		if !hasPending && !hasInFlight {
			return nil
		}

		// Wait for at least one in-flight to complete
		if hasInFlight {
			done := make(chan struct{})
			go func() {
				p.inFlightWg.Wait()
				close(done)
			}()

			select {
			case <-done:
				// Continue loop to check for more work
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

// Close flushes pending messages and closes the producer.
// After Close, further Append calls will return ErrProducerClosed.
func (p *IdempotentProducer) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.closedCh)
	p.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return p.Flush(ctx)
}

// Restart increments the epoch and resets the sequence.
// Call this when restarting the producer to establish a new session.
func (p *IdempotentProducer) Restart(ctx context.Context) error {
	if err := p.Flush(ctx); err != nil {
		return err
	}

	p.mu.Lock()
	p.epoch++
	p.nextSeq = 0
	p.mu.Unlock()
	return nil
}

// signalSeqComplete signals that a sequence has completed (success or failure).
func (p *IdempotentProducer) signalSeqComplete(epoch, seq int, err error) {
	p.seqStateMu.Lock()
	defer p.seqStateMu.Unlock()

	epochMap, ok := p.seqState[epoch]
	if !ok {
		epochMap = make(map[int]*seqState)
		p.seqState[epoch] = epochMap
	}

	state, ok := epochMap[seq]
	if ok {
		// Mark resolved and notify all waiters
		state.resolved = true
		state.err = err
		for _, waiter := range state.waiters {
			waiter <- err
			close(waiter)
		}
		state.waiters = nil
	} else {
		// No waiters yet, just mark as resolved
		epochMap[seq] = &seqState{resolved: true, err: err}
	}

	// Clean up old entries to prevent unbounded memory growth.
	// We keep entries for the last maxInFlight * 3 sequences to handle
	// potential late 409 retries from pipelining.
	cleanupThreshold := seq - p.config.MaxInFlight*3
	if cleanupThreshold > 0 {
		for oldSeq := range epochMap {
			if oldSeq < cleanupThreshold {
				delete(epochMap, oldSeq)
			}
		}
	}
}

// waitForSeq waits for a specific sequence to complete. Returns error if the sequence failed.
func (p *IdempotentProducer) waitForSeq(epoch, seq int) error {
	p.seqStateMu.Lock()

	epochMap, ok := p.seqState[epoch]
	if !ok {
		epochMap = make(map[int]*seqState)
		p.seqState[epoch] = epochMap
	}

	state, ok := epochMap[seq]
	if ok && state.resolved {
		// Already completed
		p.seqStateMu.Unlock()
		return state.err
	}

	// Not yet completed, add a waiter
	waiter := make(chan error, 1)
	if ok {
		state.waiters = append(state.waiters, waiter)
	} else {
		epochMap[seq] = &seqState{resolved: false, waiters: []chan error{waiter}}
	}
	p.seqStateMu.Unlock()

	// Wait for completion
	return <-waiter
}

// sendCurrentBatchLocked sends the current batch. Caller must hold p.mu.
func (p *IdempotentProducer) sendCurrentBatchLocked() {
	if len(p.pendingBatch) == 0 {
		return
	}

	// Wait if at in-flight limit
	if p.inFlight >= p.config.MaxInFlight {
		return
	}

	// When autoClaim is enabled and epoch hasn't been claimed yet,
	// we must wait for any in-flight batch to complete before sending more.
	// This ensures the first batch claims the epoch before pipelining begins.
	if p.config.AutoClaim && !p.epochClaimed && p.inFlight > 0 {
		return
	}

	// Take the current batch
	batch := p.pendingBatch
	seq := p.nextSeq

	p.pendingBatch = nil
	p.batchBytes = 0
	p.nextSeq++
	p.inFlight++
	p.inFlightWg.Add(1)

	// Capture epoch for this batch
	epoch := p.epoch

	// Send in background
	go func() {
		defer func() {
			p.mu.Lock()
			p.inFlight--
			p.mu.Unlock()
			p.inFlightWg.Done()
		}()

		result, err := p.doSendBatch(context.Background(), batch, seq, epoch)

		// Mark epoch as claimed after first successful batch
		// This enables full pipelining for subsequent batches
		if err == nil {
			p.mu.Lock()
			if !p.epochClaimed {
				p.epochClaimed = true
			}
			p.mu.Unlock()
		}

		// Signal completion for 409 retry coordination
		p.signalSeqComplete(epoch, seq, err)

		// Call OnError callback if configured and error occurred
		if err != nil && p.config.OnError != nil {
			p.config.OnError(err)
		}

		// Notify entries with result channels (skip nil for async appends)
		res := idempotentResult{err: err}
		if err == nil {
			res.result = result
		}
		for _, entry := range batch {
			if entry.result != nil {
				select {
				case entry.result <- res:
				default:
				}
			}
		}
	}()
}

// doSendBatch sends a batch to the server.
func (p *IdempotentProducer) doSendBatch(ctx context.Context, batch []pendingEntry, seq, epoch int) (IdempotentAppendResult, error) {
	isJSON := normalizeContentType(p.config.ContentType) == "application/json"

	var batchedBody []byte
	if isJSON {
		// For JSON mode: always send as array (server flattens one level)
		// Single append: [value] → server stores value
		// Multiple appends: [val1, val2] → server stores val1, val2
		values := make([]json.RawMessage, len(batch))
		for i, e := range batch {
			values[i] = e.jsonData
		}
		var err error
		batchedBody, err = json.Marshal(values)
		if err != nil {
			return IdempotentAppendResult{}, fmt.Errorf("json batch encode: %w", err)
		}
	} else {
		// For byte mode: concatenate all chunks
		var totalSize int
		for _, e := range batch {
			totalSize += len(e.data)
		}
		batchedBody = make([]byte, 0, totalSize)
		for _, e := range batch {
			batchedBody = append(batchedBody, e.data...)
		}
	}

	// Build headers
	headers := make(map[string]string)
	headers[headerContentType] = p.config.ContentType
	headers[headerProducerID] = p.producerID
	headers[headerProducerEpoch] = strconv.Itoa(epoch)
	headers[headerProducerSeq] = strconv.Itoa(seq)

	// Send request
	resp, err := p.client.doRequest(ctx, consts.MethodPost, p.url, batchedBody, headers)
	if err != nil {
		return IdempotentAppendResult{}, err
	}

	// Handle response
	switch resp.StatusCode() {
	case StatusNoContent:
		// Duplicate - idempotent success
		return IdempotentAppendResult{Offset: "", Duplicate: true}, nil

	case StatusOK:
		// Success
		offset := Offset(string(resp.Header.Peek(headerStreamOffset)))
		return IdempotentAppendResult{Offset: offset, Duplicate: false}, nil

	case StatusForbidden:
		// Stale epoch
		currentEpochStr := string(resp.Header.Peek(headerProducerEpoch))
		currentEpoch := epoch
		if currentEpochStr != "" {
			if parsed, err := strconv.Atoi(currentEpochStr); err == nil {
				currentEpoch = parsed
			}
		}

		if p.config.AutoClaim {
			// Auto-claim: retry with epoch+1
			newEpoch := currentEpoch + 1
			p.mu.Lock()
			p.epoch = newEpoch
			p.nextSeq = 1 // This batch uses seq 0
			p.mu.Unlock()

			return p.doSendBatch(ctx, batch, 0, newEpoch)
		}

		return IdempotentAppendResult{}, &StaleEpochError{CurrentEpoch: currentEpoch}

	case StatusConflict:
		// Sequence gap - our request arrived before an earlier sequence
		expectedSeqStr := string(resp.Header.Peek(headerProducerExpectedSeq))
		expectedSeq := 0
		if expectedSeqStr != "" {
			if parsed, err := strconv.Atoi(expectedSeqStr); err == nil {
				expectedSeq = parsed
			}
		}

		// If our seq is ahead of expectedSeq, wait for earlier sequences then retry
		// This handles HTTP request reordering with maxInFlight > 1
		if expectedSeq < seq {
			// Wait for all sequences from expectedSeq to seq-1
			for s := expectedSeq; s < seq; s++ {
				if err := p.waitForSeq(epoch, s); err != nil {
					return IdempotentAppendResult{}, err
				}
			}
			// Retry now that earlier sequences have completed
			return p.doSendBatch(ctx, batch, seq, epoch)
		}

		// If expectedSeq >= seq, something is wrong (shouldn't happen) - throw error
		receivedSeqStr := string(resp.Header.Peek(headerProducerReceivedSeq))
		receivedSeq := seq
		if receivedSeqStr != "" {
			if parsed, err := strconv.Atoi(receivedSeqStr); err == nil {
				receivedSeq = parsed
			}
		}

		return IdempotentAppendResult{}, &SequenceGapError{
			ExpectedSeq: expectedSeq,
			ReceivedSeq: receivedSeq,
		}

	case StatusBadRequest:
		return IdempotentAppendResult{}, newStreamError("append", p.url, resp.StatusCode(), ErrBadRequest)

	default:
		return IdempotentAppendResult{}, newStreamError("append", p.url, resp.StatusCode(), errorFromStatus(resp.StatusCode()))
	}
}
