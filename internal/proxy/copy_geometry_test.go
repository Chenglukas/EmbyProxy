package proxy

import (
	"bytes"
	"io"
	"testing"
)

func TestCapGeometryToHint(t *testing.T) {
	full := streamGeometry{size: streamBufferSize, depth: streamBufferDepth}
	cases := []struct {
		name string
		hint int64
		want streamGeometry
	}{
		{name: "unknown length keeps full geometry", hint: 0, want: full},
		{name: "negative length keeps full geometry", hint: -1, want: full},
		{name: "large body keeps full geometry", hint: 1 << 30, want: full},
		{name: "exactly full geometry", hint: full.bytes(), want: full},
		{name: "single min chunk", hint: int64(streamMinBufferSize), want: streamGeometry{size: streamMinBufferSize, depth: 1}},
		{name: "just above min chunk", hint: int64(streamMinBufferSize) + 1, want: streamGeometry{size: streamMinBufferSize, depth: 1}},
		{name: "half megabyte", hint: 512 << 10, want: streamGeometry{size: 256 << 10, depth: 2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := capGeometryToHint(full, tc.hint)
			if got != tc.want {
				t.Fatalf("capGeometryToHint(%d) = %+v, want %+v", tc.hint, got, tc.want)
			}
			if tc.hint > 0 && got.bytes() > tc.hint && got != (streamGeometry{size: streamMinBufferSize, depth: 1}) {
				t.Fatalf("geometry %+v reserves %d bytes for hint %d", got, got.bytes(), tc.hint)
			}
		})
	}
}

func TestCopyStreamPipelinedHintSmallBodyUsesDirectPath(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), int(streamMinBufferSize))
	for _, hint := range []int64{0, 1, int64(len(payload))} {
		var out bytes.Buffer
		reader := &bodyCopyReader{reader: bytes.NewReader(payload)}
		writer := &bodyCopyWriter{writer: &out}
		n, readErr, writeErr := copyStreamPipelinedHint(writer, reader, hint)
		if n != int64(len(payload)) || out.Len() != len(payload) {
			t.Fatalf("hint=%d: copied %d bytes, out=%d", hint, n, out.Len())
		}
		if writeErr != nil {
			t.Fatalf("hint=%d: write error %v", hint, writeErr)
		}
		if readErr != nil && readErr != io.EOF {
			t.Fatalf("hint=%d: read error %v", hint, readErr)
		}
	}
}
