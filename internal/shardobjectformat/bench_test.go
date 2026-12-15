package shardobjectformat

import (
	"bytes"
	"testing"
)

const (
	benchBlockSize = 1 << 20
	benchBlocks    = 8
)

func BenchmarkWriter(b *testing.B) {
	h := testHeader(benchBlockSize, 0, benchBlocks*4*benchBlockSize)
	blocks := randomBlocks(benchBlocks, benchBlockSize, 1)
	size, err := ObjectSize(h)
	if err != nil {
		b.Fatal(err)
	}

	var buf bytes.Buffer
	buf.Grow(int(size))

	b.SetBytes(size)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Reset()
		w, err := NewWriter(&buf, h)
		if err != nil {
			b.Fatal(err)
		}
		for j, block := range blocks {
			if err := w.WriteBlock(uint64(j), block); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkReader(b *testing.B) {
	h := testHeader(benchBlockSize, 0, benchBlocks*4*benchBlockSize)
	blocks := randomBlocks(benchBlocks, benchBlockSize, 1)
	data, err := assembleObject(h, blocks)
	if err != nil {
		b.Fatal(err)
	}

	buf := make([]byte, benchBlockSize)
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := NewReader(bytesOpener(data), h)
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < benchBlocks; j++ {
			if err := r.ReadBlock(uint64(j), buf); err != nil {
				b.Fatal(err)
			}
		}
	}
}
