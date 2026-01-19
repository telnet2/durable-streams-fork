package durablestreams

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOffset_IsStart(t *testing.T) {
	tests := []struct {
		name   string
		offset Offset
		want   bool
	}{
		{"start offset", StartOffset, true},
		{"empty offset", Offset(""), true},
		{"now offset", NowOffset, false},
		{"regular offset", Offset("12345"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.offset.IsStart())
		})
	}
}

func TestOffset_IsNow(t *testing.T) {
	tests := []struct {
		name   string
		offset Offset
		want   bool
	}{
		{"now offset", NowOffset, true},
		{"start offset", StartOffset, false},
		{"empty offset", Offset(""), false},
		{"regular offset", Offset("12345"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.offset.IsNow())
		})
	}
}

func TestOffset_String(t *testing.T) {
	tests := []struct {
		name   string
		offset Offset
		want   string
	}{
		{"start offset", StartOffset, "-1"},
		{"empty offset", Offset(""), "-1"},
		{"now offset", NowOffset, "now"},
		{"regular offset", Offset("12345"), "12345"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.offset.String())
		})
	}
}

func TestOffset_IsEmpty(t *testing.T) {
	tests := []struct {
		name   string
		offset Offset
		want   bool
	}{
		{"empty offset", Offset(""), true},
		{"start offset", StartOffset, false},
		{"now offset", NowOffset, false},
		{"regular offset", Offset("12345"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.offset.IsEmpty())
		})
	}
}
