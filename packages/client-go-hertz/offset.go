package durablestreams

// Offset represents a position within a stream.
// Offsets are opaque, lexicographically sortable tokens.
// Clients should not interpret offset structure.
type Offset string

// Special offset values defined by the protocol.
const (
	// StartOffset represents the beginning of the stream.
	// Equivalent to offset=-1 in the protocol.
	StartOffset Offset = "-1"

	// NowOffset represents the current tail position.
	// Using this offset skips all existing data and reads only new data.
	NowOffset Offset = "now"
)

// IsStart returns true if this is the start offset (-1).
func (o Offset) IsStart() bool {
	return o == StartOffset || o == ""
}

// IsNow returns true if this is the "now" offset.
func (o Offset) IsNow() bool {
	return o == NowOffset
}

// String returns the string representation of the offset.
func (o Offset) String() string {
	if o == "" {
		return string(StartOffset)
	}
	return string(o)
}

// IsEmpty returns true if the offset is empty.
func (o Offset) IsEmpty() bool {
	return o == ""
}
