package sse

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParser_ParseDataEvent(t *testing.T) {
	input := `event: data
data: hello world

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)

	dataEvent, ok := event.(DataEvent)
	require.True(t, ok)
	assert.Equal(t, "hello world", dataEvent.Data)
}

func TestParser_ParseControlEvent(t *testing.T) {
	input := `event: control
data: {"streamNextOffset":"12345","streamCursor":"abc","upToDate":true}

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)

	controlEvent, ok := event.(ControlEvent)
	require.True(t, ok)
	assert.Equal(t, "12345", controlEvent.StreamNextOffset)
	assert.Equal(t, "abc", controlEvent.StreamCursor)
	assert.True(t, controlEvent.UpToDate)
}

func TestParser_MultilineData(t *testing.T) {
	input := `event: data
data: [
data: {"k":"v"},
data: {"k":"w"},
data: ]

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)

	dataEvent, ok := event.(DataEvent)
	require.True(t, ok)
	// Lines should be joined with newlines
	assert.Contains(t, dataEvent.Data, `{"k":"v"}`)
	assert.Contains(t, dataEvent.Data, `{"k":"w"}`)
}

func TestParser_MultipleEvents(t *testing.T) {
	input := `event: data
data: first

event: data
data: second

`
	parser := NewParser(strings.NewReader(input))

	// First event
	event1, err := parser.Next()
	require.NoError(t, err)
	assert.Equal(t, "first", event1.(DataEvent).Data)

	// Second event
	event2, err := parser.Next()
	require.NoError(t, err)
	assert.Equal(t, "second", event2.(DataEvent).Data)
}

func TestParser_EOF(t *testing.T) {
	input := `event: data
data: test

`
	parser := NewParser(strings.NewReader(input))

	// First event
	_, err := parser.Next()
	require.NoError(t, err)

	// EOF
	_, err = parser.Next()
	assert.Equal(t, io.EOF, err)
}

func TestParser_InvalidControlEventJSON(t *testing.T) {
	input := `event: control
data: not valid json

`
	parser := NewParser(strings.NewReader(input))

	_, err := parser.Next()
	assert.ErrorIs(t, err, ErrInvalidControlEvent)
}

func TestParser_DataWithLeadingSpace(t *testing.T) {
	// Per SSE spec, the space after "data:" should be optional
	input := `event: data
data: with space
data:without space

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)

	dataEvent, ok := event.(DataEvent)
	require.True(t, ok)
	// Both should be handled
	assert.Contains(t, dataEvent.Data, "with space")
	assert.Contains(t, dataEvent.Data, "without space")
}

func TestParser_IgnoresUnknownEventTypes(t *testing.T) {
	input := `event: unknown
data: ignored

event: data
data: real data

`
	parser := NewParser(strings.NewReader(input))

	// Should skip the unknown event and return the data event
	event, err := parser.Next()
	require.NoError(t, err)

	dataEvent, ok := event.(DataEvent)
	require.True(t, ok)
	assert.Equal(t, "real data", dataEvent.Data)
}

func TestParser_ControlEventMinimalFields(t *testing.T) {
	input := `event: control
data: {"streamNextOffset":"12345"}

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)

	controlEvent, ok := event.(ControlEvent)
	require.True(t, ok)
	assert.Equal(t, "12345", controlEvent.StreamNextOffset)
	assert.Empty(t, controlEvent.StreamCursor)
	assert.False(t, controlEvent.UpToDate)
}

func TestParser_EmptyDataEvent(t *testing.T) {
	// Data event without any data lines should be skipped
	input := `event: data

event: data
data: real

`
	parser := NewParser(strings.NewReader(input))

	event, err := parser.Next()
	require.NoError(t, err)
	assert.Equal(t, "real", event.(DataEvent).Data)
}
