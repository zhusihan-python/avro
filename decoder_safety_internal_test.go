package avro

import (
	"bytes"
	"errors"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_MaxAllocSizeSemantics(t *testing.T) {
	assert.Equal(t, 1_048_576, defaultMaxAllocEntries)

	tests := []struct {
		name      string
		slice     int
		maps      int
		wantSlice int
		wantMap   int
	}{
		{name: "zero selects the default", wantSlice: defaultMaxAllocEntries, wantMap: defaultMaxAllocEntries},
		{name: "positive is the limit", slice: 5, maps: 7, wantSlice: 5, wantMap: 7},
		{name: "negative disables the limit", slice: -1, maps: -1, wantSlice: maxAllocSize, wantMap: maxAllocSize},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := Config{MaxSliceAllocSize: test.slice, MaxMapAllocSize: test.maps}.Freeze().(*frozenConfig)

			assert.Equal(t, test.wantSlice, cfg.getMaxSliceAllocSize())
			assert.Equal(t, test.wantMap, cfg.getMaxMapAllocSize())
		})
	}
}

func TestMaxSliceLen(t *testing.T) {
	max := uintptr(maxAllocSize) / 2
	tests := []struct {
		name     string
		elemSize uintptr
		want     int
	}{
		{name: "empty element", elemSize: 0, want: int(max)},
		{name: "byte element", elemSize: 1, want: int(max)},
		{name: "word element", elemSize: 8, want: int(max / 8)},
		{name: "element fills the limit", elemSize: max, want: 1},
		{name: "element exceeds the limit", elemSize: max + 1, want: 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, maxSliceLen(test.elemSize))
		})
	}
}

type failingValDecoder struct {
	calls int
}

func (d *failingValDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	d.calls++
	r.Error = errors.New("test")
}

func TestSliceSkipDecoderStopsOnError(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, 512)
	w.WriteBlockHeader(3, 0)
	require.NoError(t, w.Flush())
	r := NewReader(bytes.NewReader(buf.Bytes()), 512)

	dec := &failingValDecoder{}
	(&sliceSkipDecoder{decoder: dec}).Decode(nil, r)

	assert.EqualError(t, r.Error, "test")
	assert.Equal(t, 1, dec.calls)
}

func TestMapSkipDecoderStopsOnError(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, 512)
	w.WriteBlockHeader(3, 0)
	w.WriteString("a")
	require.NoError(t, w.Flush())
	r := NewReader(bytes.NewReader(buf.Bytes()), 512)

	dec := &failingValDecoder{}
	(&mapSkipDecoder{decoder: dec}).Decode(nil, r)

	assert.EqualError(t, r.Error, "test")
	assert.Equal(t, 1, dec.calls)
}

func TestSkipDecodersEntryLimit(t *testing.T) {
	schema := MustParse(`{"type":"array", "items": "int"}`)
	api := Config{MaxSliceAllocSize: 4, MaxMapAllocSize: 4}.Freeze()

	t.Run("block without byte size is limited", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, 512)
		w.WriteBlockHeader(5, 0)
		require.NoError(t, w.Flush())
		r := NewReader(bytes.NewReader(buf.Bytes()), 512, WithReaderConfig(api))

		createSkipDecoder(schema).Decode(nil, r)

		assert.EqualError(t, r.Error, "avro: skip array: size is greater than `Config.MaxSliceAllocSize`")
	})

	t.Run("block with byte size is skipped without decoding entries", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, 512)
		w.WriteBlockHeader(5, 5)
		for i := int32(0); i < 5; i++ {
			w.WriteInt(i)
		}
		w.WriteBlockHeader(0, 0)
		require.NoError(t, w.Flush())
		r := NewReader(bytes.NewReader(buf.Bytes()), 512, WithReaderConfig(api))

		createSkipDecoder(schema).Decode(nil, r)

		require.NoError(t, r.Error)
	})
}
