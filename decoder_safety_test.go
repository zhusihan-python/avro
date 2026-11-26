package avro_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertBlockHeader writes a legal block header with the given encoded count and byte
// size and checks what the Reader makes of it.
func assertBlockHeader(t *testing.T, length, size int64, wantLen int64, wantErr string) {
	t.Helper()

	var buf bytes.Buffer
	w := avro.NewWriter(&buf, 512)
	w.WriteLong(length)
	if length < 0 {
		w.WriteLong(size)
	}
	require.NoError(t, w.Flush())

	r := avro.NewReader(bytes.NewReader(buf.Bytes()), 512)
	gotLen, gotSize := r.ReadBlockHeader()

	if wantErr != "" {
		assert.EqualError(t, r.Error, wantErr)
		assert.Zero(t, gotLen)
		assert.Zero(t, gotSize)
		return
	}
	require.NoError(t, r.Error)
	assert.Equal(t, wantLen, gotLen)
	assert.Equal(t, size, gotSize)
}

func TestReader_ReadBlockHeaderBoundaries(t *testing.T) {
	tests := []struct {
		name    string
		length  int64
		size    int64
		wantLen int64
		wantErr string
	}{
		{name: "max count", length: math.MaxInt, wantLen: math.MaxInt},
		{name: "max count with max byte size", length: -math.MaxInt, size: math.MaxInt, wantLen: math.MaxInt},
		{name: "count cannot be negated", length: math.MinInt, wantErr: "avro: read block header: block length is too small"},
		{name: "byte size is negative", length: -2, size: -1, wantErr: "avro: read block header: block size is too small"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertBlockHeader(t, test.length, test.size, test.wantLen, test.wantErr)
		})
	}
}

func TestReader_SkipNBytesInt64(t *testing.T) {
	tests := []struct {
		name    string
		n       int64
		wantErr string
	}{
		{name: "zero", n: 0},
		{name: "max is only limited by the input", n: math.MaxInt, wantErr: "EOF"},
		{name: "negative", n: -1, wantErr: "avro: skip n bytes: n is negative"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := avro.NewReader(bytes.NewReader([]byte{0x01}), 512)

			r.SkipNBytesInt64(test.n)

			if test.wantErr == "" {
				require.NoError(t, r.Error)
				return
			}
			assert.EqualError(t, r.Error, test.wantErr)
		})
	}
}

func TestDecoder_ArrayCumulativeEntryLimit(t *testing.T) {
	schema := avro.MustParse(`{"type":"array", "items": "int"}`)
	tests := []struct {
		name        string
		blockLength int
		value       []int
		wantErr     bool
	}{
		{name: "limit reached in one block", blockLength: 10, value: []int{1, 2, 3, 4}},
		{name: "limit exceeded in one block", blockLength: 10, value: []int{1, 2, 3, 4, 5}, wantErr: true},
		{name: "limit reached over blocks", blockLength: 2, value: []int{1, 2, 3, 4}},
		{name: "limit exceeded over blocks", blockLength: 2, value: []int{1, 2, 3, 4, 5}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxSliceAllocSize: 4, BlockLength: test.blockLength}.Freeze()
			data, err := api.Marshal(schema, test.value)
			require.NoError(t, err)

			var got []int
			err = api.Unmarshal(schema, data, &got)

			if test.wantErr {
				assert.EqualError(t, err, "avro: decode array: size is greater than `Config.MaxSliceAllocSize`")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.value, got)
		})
	}
}

func TestDecoder_MapCumulativeEntryLimit(t *testing.T) {
	schema := avro.MustParse(`{"type":"map", "values": "int"}`)
	tests := []struct {
		name        string
		blockLength int
		value       map[string]int
		wantErr     bool
	}{
		{name: "limit reached in one block", blockLength: 10, value: map[string]int{"a": 1, "b": 2, "c": 3, "d": 4}},
		{name: "limit exceeded in one block", blockLength: 10, value: map[string]int{"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}, wantErr: true},
		{name: "limit reached over blocks", blockLength: 2, value: map[string]int{"a": 1, "b": 2, "c": 3, "d": 4}},
		{name: "limit exceeded over blocks", blockLength: 2, value: map[string]int{"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxMapAllocSize: 4, BlockLength: test.blockLength}.Freeze()
			data, err := api.Marshal(schema, test.value)
			require.NoError(t, err)

			var got map[string]int
			err = api.Unmarshal(schema, data, &got)

			if test.wantErr {
				assert.EqualError(t, err, "avro: decode map: size is greater than `Config.MaxMapAllocSize`")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.value, got)
		})
	}
}

func TestDecoder_MapUnmarshallerCumulativeEntryLimit(t *testing.T) {
	schema := avro.MustParse(`{"type":"map", "values": "string"}`)
	api := avro.Config{MaxMapAllocSize: 2, BlockLength: 1}.Freeze()
	data, err := api.Marshal(schema, map[string]string{"1": "foo", "2": "bar", "3": "baz"})
	require.NoError(t, err)

	var got map[*textUnmarshallerInt]string
	err = api.Unmarshal(schema, data, &got)

	assert.EqualError(t, err, "avro: decode map: size is greater than `Config.MaxMapAllocSize`")
}

type textUnmarshallerCounter int

var textUnmarshallerCounterCalls int

func (t *textUnmarshallerCounter) UnmarshalText([]byte) error {
	textUnmarshallerCounterCalls++
	return nil
}

func TestDecoder_MapUnmarshallerStopsOnDecodeError(t *testing.T) {
	schema := avro.MustParse(`{"type":"map", "values": "string"}`)
	api := avro.Config{MaxByteSliceSize: 2}.Freeze()
	data, err := api.Marshal(schema, map[string]string{"a": "foo", "b": "bar", "c": "baz"})
	require.NoError(t, err)

	textUnmarshallerCounterCalls = 0
	var got map[*textUnmarshallerCounter]string
	err = api.Unmarshal(schema, data, &got)

	assert.ErrorContains(t, err, "Config.MaxByteSliceSize")
	assert.Equal(t, 1, textUnmarshallerCounterCalls)
}

func TestReader_ReadArrayCumulativeEntryLimit(t *testing.T) {
	schema := avro.MustParse(`{"type":"array", "items": "string"}`)
	tests := []struct {
		name        string
		blockLength int
		value       []string
		wantErr     bool
	}{
		{name: "limit reached in one block", blockLength: 10, value: []string{"a", "b", "c", "d"}},
		{name: "limit exceeded in one block", blockLength: 10, value: []string{"a", "b", "c", "d", "e"}, wantErr: true},
		{name: "limit reached over blocks", blockLength: 2, value: []string{"a", "b", "c", "d"}},
		{name: "limit exceeded over blocks", blockLength: 2, value: []string{"a", "b", "c", "d", "e"}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxSliceAllocSize: 4, BlockLength: test.blockLength}.Freeze()
			data, err := api.Marshal(schema, test.value)
			require.NoError(t, err)

			r := avro.NewReader(bytes.NewReader(data), 512, avro.WithReaderConfig(api))
			got := r.ReadNext(schema)

			if test.wantErr {
				assert.EqualError(t, r.Error, "avro: ReadArrayCB: size is greater than `Config.MaxSliceAllocSize`")
				return
			}
			require.NoError(t, r.Error)
			assert.Equal(t, []any{"a", "b", "c", "d"}, got)
		})
	}
}

func TestReader_ReadMapCumulativeEntryLimit(t *testing.T) {
	schema := avro.MustParse(`{"type":"map", "values": "string"}`)
	tests := []struct {
		name        string
		blockLength int
		value       map[string]string
		wantErr     bool
	}{
		{name: "limit reached in one block", blockLength: 10, value: map[string]string{"a": "1", "b": "2", "c": "3", "d": "4"}},
		{name: "limit exceeded in one block", blockLength: 10, value: map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5"}, wantErr: true},
		{name: "limit reached over blocks", blockLength: 2, value: map[string]string{"a": "1", "b": "2", "c": "3", "d": "4"}},
		{name: "limit exceeded over blocks", blockLength: 2, value: map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5"}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxMapAllocSize: 4, BlockLength: test.blockLength}.Freeze()
			data, err := api.Marshal(schema, test.value)
			require.NoError(t, err)

			r := avro.NewReader(bytes.NewReader(data), 512, avro.WithReaderConfig(api))
			got := r.ReadNext(schema)

			if test.wantErr {
				assert.EqualError(t, r.Error, "avro: ReadMapCB: size is greater than `Config.MaxMapAllocSize`")
				return
			}
			require.NoError(t, r.Error)
			assert.Equal(t, map[string]any{"a": "1", "b": "2", "c": "3", "d": "4"}, got)
		})
	}
}

func TestReader_ReadArrayStopsOnDecodeError(t *testing.T) {
	schema := avro.MustParse(`{"type":"array", "items": "string"}`)
	api := avro.Config{MaxByteSliceSize: 2}.Freeze()
	data, err := api.Marshal(schema, []string{"foo", "bar", "baz"})
	require.NoError(t, err)

	r := avro.NewReader(bytes.NewReader(data), 512, avro.WithReaderConfig(api))
	got := r.ReadNext(schema)

	assert.ErrorContains(t, r.Error, "Config.MaxByteSliceSize")
	assert.Len(t, got, 1)
}

func TestReader_ReadMapStopsOnDecodeError(t *testing.T) {
	schema := avro.MustParse(`{"type":"map", "values": "string"}`)
	api := avro.Config{MaxByteSliceSize: 2}.Freeze()
	data, err := api.Marshal(schema, map[string]string{"a": "foo", "b": "bar", "c": "baz"})
	require.NoError(t, err)

	r := avro.NewReader(bytes.NewReader(data), 512, avro.WithReaderConfig(api))
	got := r.ReadNext(schema)

	assert.ErrorContains(t, r.Error, "Config.MaxByteSliceSize")
	assert.Len(t, got, 1)
}

// Decoding into an any, as validators that round trip a payload do, resolves to the
// typed array and map decoders, so their limits apply to that use too.
func TestUnmarshal_CollectionLimitIntoAny(t *testing.T) {
	tests := []struct {
		name    string
		schema  string
		value   any
		api     avro.API
		wantErr string
	}{
		{
			name:    "array",
			schema:  `{"type":"array", "items": "string"}`,
			value:   []string{"a", "b", "c"},
			api:     avro.Config{MaxSliceAllocSize: 2}.Freeze(),
			wantErr: "avro: decode array: size is greater than `Config.MaxSliceAllocSize`",
		},
		{
			name:    "map",
			schema:  `{"type":"map", "values": "string"}`,
			value:   map[string]string{"a": "1", "b": "2", "c": "3"},
			api:     avro.Config{MaxMapAllocSize: 2}.Freeze(),
			wantErr: "avro: decode map: size is greater than `Config.MaxMapAllocSize`",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			data, err := test.api.Marshal(schema, test.value)
			require.NoError(t, err)

			var got any
			err = test.api.Unmarshal(schema, data, &got)

			assert.EqualError(t, err, test.wantErr)
		})
	}
}
