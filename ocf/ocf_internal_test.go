package ocf

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBlockSize(t *testing.T) {
	tests := []struct {
		name   string
		size   int64
		want   int
		wantOK bool
	}{
		{name: "negative", size: -1},
		{name: "zero", size: 0, want: 0, wantOK: true},
		{name: "max", size: math.MaxInt, want: math.MaxInt, wantOK: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := blockSize(test.size)

			assert.Equal(t, test.want, got)
			assert.Equal(t, test.wantOK, ok)
		})
	}
}
