package durablestreams

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseJSONBatch_Array(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`[{"type":"a"},{"type":"b"},{"type":"c"}]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 3)

	assert.Equal(t, "a", items[0].Type)
	assert.Equal(t, "b", items[1].Type)
	assert.Equal(t, "c", items[2].Type)
}

func TestParseJSONBatch_SingleObject(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`{"type":"single"}`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "single", items[0].Type)
}

func TestParseJSONBatch_EmptyArray(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`[]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 0)
}

func TestParseJSONBatch_InvalidJSON(t *testing.T) {
	type Event struct {
		Type string `json:"type"`
	}

	data := []byte(`not json`)

	_, err := parseJSONBatch[Event](data)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid JSON")
}

func TestParseJSONBatch_PrimitiveTypes(t *testing.T) {
	// Test with primitive types
	data := []byte(`[1, 2, 3, 4, 5]`)

	items, err := parseJSONBatch[int](data)
	require.NoError(t, err)
	require.Len(t, items, 5)

	assert.Equal(t, []int{1, 2, 3, 4, 5}, items)
}

func TestParseJSONBatch_StringArray(t *testing.T) {
	data := []byte(`["a", "b", "c"]`)

	items, err := parseJSONBatch[string](data)
	require.NoError(t, err)
	require.Len(t, items, 3)

	assert.Equal(t, []string{"a", "b", "c"}, items)
}

func TestParseJSONBatch_MapType(t *testing.T) {
	data := []byte(`[{"key1":"val1"},{"key2":"val2"}]`)

	items, err := parseJSONBatch[map[string]string](data)
	require.NoError(t, err)
	require.Len(t, items, 2)

	assert.Equal(t, "val1", items[0]["key1"])
	assert.Equal(t, "val2", items[1]["key2"])
}

func TestParseJSONBatch_NestedStructs(t *testing.T) {
	type Inner struct {
		Value int `json:"value"`
	}
	type Outer struct {
		Name  string `json:"name"`
		Inner Inner  `json:"inner"`
	}

	data := []byte(`[{"name":"test","inner":{"value":42}}]`)

	items, err := parseJSONBatch[Outer](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "test", items[0].Name)
	assert.Equal(t, 42, items[0].Inner.Value)
}

func TestParseJSONBatch_NullValues(t *testing.T) {
	type Event struct {
		Type  string  `json:"type"`
		Value *string `json:"value"`
	}

	data := []byte(`[{"type":"test","value":null}]`)

	items, err := parseJSONBatch[Event](data)
	require.NoError(t, err)
	require.Len(t, items, 1)

	assert.Equal(t, "test", items[0].Type)
	assert.Nil(t, items[0].Value)
}
