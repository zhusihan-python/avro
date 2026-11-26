//go:build 386 || arm || mips || mipsle

package avro_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// On 32-bit platforms the platform int is narrower than the wire's long, so counts and
// sizes that do not fit must be rejected instead of being truncated.

func TestReader_ReadBlockHeaderBoundaries32Bit(t *testing.T) {
	tests := []struct {
		name    string
		length  int64
		size    int64
		wantErr string
	}{
		{name: "count exceeds int", length: int64(math.MaxInt) + 1, wantErr: "avro: read block header: block length is too big"},
		{name: "count below int range", length: int64(math.MinInt) - 1, wantErr: "avro: read block header: block length is too small"},
		{name: "byte size exceeds int", length: -2, size: int64(math.MaxInt) + 1, wantErr: "avro: read block header: block size is too big"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertBlockHeader(t, test.length, test.size, 0, test.wantErr)
		})
	}
}

func TestReader_SkipNBytesInt64ExceedsInt(t *testing.T) {
	r := avro.NewReader(bytes.NewReader([]byte{0x01}), 512)

	r.SkipNBytesInt64(int64(math.MaxInt) + 1)

	assert.EqualError(t, r.Error, "avro: skip n bytes: n exceeds max int")
}

func TestReader_ReadStringLengthExceedsInt(t *testing.T) {
	var buf bytes.Buffer
	w := avro.NewWriter(&buf, 512)
	w.WriteLong(int64(math.MaxInt) + 1)
	require.NoError(t, w.Flush())

	// The byte slice limit is disabled, so only the platform int bounds the length.
	r := avro.NewReader(bytes.NewReader(buf.Bytes()), 512, avro.WithReaderConfig(avro.Config{MaxByteSliceSize: -1}.Freeze()))
	_ = r.ReadString()

	assert.EqualError(t, r.Error, "avro: ReadSTRING: string length is too big")
}
