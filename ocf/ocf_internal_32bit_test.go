//go:build 386 || arm || mips || mipsle

package ocf

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBlockSizeExceedsInt(t *testing.T) {
	got, ok := blockSize(int64(math.MaxInt) + 1)

	assert.Zero(t, got)
	assert.False(t, ok)
}
