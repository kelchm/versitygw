// Copyright 2026 Versity Software
// This file is licensed under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//go:build linux

package posix

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/versity/versitygw/backend/meta"
)

func TestODirectReaderRanges(t *testing.T) {
	const objSize = 3*1024*1024 + 777
	data := make([]byte, objSize)
	rand.New(rand.NewSource(3)).Read(data)

	path := filepath.Join(t.TempDir(), "obj")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	ranges := []struct{ off, length int64 }{
		{0, objSize},
		{0, 0},
		{1, 1},
		{4095, 2},
		{123457, 1024*1024 + 3},
		{objSize - 777, 777},
		{objSize - 1, 1},
	}

	for _, direct := range []bool{false, true} {
		for _, rg := range ranges {
			for _, useWriteTo := range []bool{false, true} {
				f, err := openDataRead(path, direct)
				if err != nil {
					t.Fatal(err)
				}
				if direct && !isODirectFile(f) {
					f.Close()
					t.Skip("O_DIRECT not supported on temp filesystem")
				}

				r := newODirectReader(f, rg.off, rg.length, 64*1024+1)
				var got bytes.Buffer
				if useWriteTo {
					_, err = r.WriteTo(&got)
				} else {
					_, err = io.Copy(&got, struct{ io.Reader }{r})
				}
				if err != nil {
					t.Fatalf("direct=%v off=%d len=%d writeTo=%v: %v", direct, rg.off, rg.length, useWriteTo, err)
				}
				if !bytes.Equal(got.Bytes(), data[rg.off:rg.off+rg.length]) {
					t.Fatalf("direct=%v off=%d len=%d writeTo=%v: content mismatch", direct, rg.off, rg.length, useWriteTo)
				}
				if direct && rg.off == 1 && rg.length == 1 && r.bufLen != odirectAlign {
					t.Fatalf("small range read %d bytes, want %d", r.bufLen, odirectAlign)
				}
				if direct && !r.direct {
					t.Fatalf("off=%d len=%d: fell back to buffered I/O", rg.off, rg.length)
				}
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

func TestODirectReaderTruncatedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "obj")
	if err := os.WriteFile(path, make([]byte, 1000), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}

	r := newODirectReader(f, 0, 2000, 4096)
	defer r.Close()
	if _, err := io.Copy(io.Discard, struct{ io.Reader }{r}); err != io.ErrUnexpectedEOF {
		t.Fatalf("got %v, want %v", err, io.ErrUnexpectedEOF)
	}
}

func TestSequentialReadHint(t *testing.T) {
	const fileSize = 32 << 20
	path := filepath.Join(t.TempDir(), "large.bin")
	createSparseFile := func(p string, size int64) {
		t.Helper()
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	createSparseFile(path, fileSize)

	var (
		calls    int
		lastFD   int
		fakeErr  error
		origFunc = fadviseSequential
	)
	fadviseSequential = func(fd int) error {
		calls++
		lastFD = fd
		return fakeErr
	}
	t.Cleanup(func() { fadviseSequential = origFunc })

	for _, tc := range []struct {
		name           string
		startOffset    int64
		length         int64
		hint           bool
		fadviseErr     error
		wantCalls      int
		wantBareOSFile bool
	}{
		{
			name:           "switch off on large full read",
			startOffset:    0,
			length:         fileSize,
			hint:           false,
			wantCalls:      0,
			wantBareOSFile: true,
		},
		{
			name:           "switch on for large full read preserves *os.File",
			startOffset:    0,
			length:         fileSize,
			hint:           true,
			wantCalls:      1,
			wantBareOSFile: true,
		},
		{
			name:           "switch on for exact 16 MiB range",
			startOffset:    1 << 20,
			length:         sequentialReadHintMinSize,
			hint:           true,
			wantCalls:      1,
			wantBareOSFile: false,
		},
		{
			name:           "switch on below 16 MiB threshold range",
			startOffset:    0,
			length:         sequentialReadHintMinSize - 1,
			hint:           true,
			wantCalls:      0,
			wantBareOSFile: false,
		},
		{
			name:           "fadvise error is best effort and does not fail GET",
			startOffset:    0,
			length:         fileSize,
			hint:           true,
			fadviseErr:     errors.New("simulated fadvise error"),
			wantCalls:      1,
			wantBareOSFile: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, lastFD, fakeErr = 0, -1, tc.fadviseErr
			f, err := openDataRead(path, false)
			if err != nil {
				t.Fatal(err)
			}
			expectedFD := int(f.Fd())

			body, err := buildGetObjectBody(f, path, tc.startOffset, tc.length, fileSize, false, defaultIOBufferSize, tc.hint)
			if err != nil {
				f.Close()
				t.Fatalf("buildGetObjectBody: %v", err)
			}
			defer body.Close()

			if calls != tc.wantCalls {
				t.Fatalf("fadvise calls = %d, want %d", calls, tc.wantCalls)
			}
			if tc.wantCalls > 0 && lastFD != expectedFD {
				t.Fatalf("fadvise fd = %d, want %d", lastFD, expectedFD)
			}
			_, isFile := body.(*os.File)
			if isFile != tc.wantBareOSFile {
				t.Fatalf("body is *os.File = %v (type %T), want %v", isFile, body, tc.wantBareOSFile)
			}
		})
	}

	t.Run("small object below 16 MiB skipped", func(t *testing.T) {
		smallPath := filepath.Join(t.TempDir(), "small.bin")
		const smallSize = sequentialReadHintMinSize - 1
		createSparseFile(smallPath, smallSize)

		calls, fakeErr = 0, nil
		f, err := openDataRead(smallPath, false)
		if err != nil {
			t.Fatal(err)
		}
		body, err := buildGetObjectBody(f, smallPath, 0, smallSize, smallSize, false, defaultIOBufferSize, true)
		if err != nil {
			f.Close()
			t.Fatalf("buildGetObjectBody: %v", err)
		}
		defer body.Close()

		if calls != 0 {
			t.Fatalf("fadvise calls = %d, want 0", calls)
		}
		if _, ok := body.(*os.File); !ok {
			t.Fatalf("body type = %T, want *os.File", body)
		}
	})

	t.Run("O_DIRECT fallback to buffered still issues hint", func(t *testing.T) {
		calls, fakeErr = 0, nil
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		body, err := buildGetObjectBody(f, path, 0, fileSize, fileSize, true, defaultIOBufferSize, true)
		if err != nil {
			f.Close()
			t.Fatalf("buildGetObjectBody: %v", err)
		}
		defer body.Close()

		if calls != 1 {
			t.Fatalf("fadvise calls = %d, want 1 when O_DIRECT fell back to buffered", calls)
		}
		if _, ok := body.(*os.File); !ok {
			t.Fatalf("body type = %T, want *os.File", body)
		}
	})

	t.Run("O_DIRECT skips sequential read hint", func(t *testing.T) {
		calls, fakeErr = 0, nil
		f, err := openDataRead(path, true)
		if err != nil {
			t.Fatal(err)
		}
		if !isODirectFile(f) {
			f.Close()
			t.Skip("O_DIRECT not supported on temp filesystem")
		}
		body, err := buildGetObjectBody(f, path, 0, fileSize, fileSize, true, defaultIOBufferSize, true)
		if err != nil {
			f.Close()
			t.Fatalf("buildGetObjectBody: %v", err)
		}
		defer body.Close()

		if calls != 0 {
			t.Fatalf("fadvise calls = %d, want 0 for O_DIRECT", calls)
		}
		if _, ok := body.(*odirectReader); !ok {
			t.Fatalf("body type = %T, want *odirectReader", body)
		}
	})

	t.Run("GetObject end-to-end wiring", func(t *testing.T) {
		ctx := context.Background()
		bucket, key := "testbucket", "large.bin"

		for _, tc := range []struct {
			name           string
			hint           bool
			byteRange      string
			wantCalls      int
			wantBareOSFile bool
		}{
			{name: "off full", hint: false, wantCalls: 0, wantBareOSFile: true},
			{name: "on full", hint: true, wantCalls: 1, wantBareOSFile: true},
			{
				name:           "on large range",
				hint:           true,
				byteRange:      fmt.Sprintf("bytes=0-%d", sequentialReadHintMinSize-1),
				wantCalls:      1,
				wantBareOSFile: false,
			},
			{
				name:           "on small range",
				hint:           true,
				byteRange:      fmt.Sprintf("bytes=0-%d", sequentialReadHintMinSize-2),
				wantCalls:      0,
				wantBareOSFile: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sidecarDir := t.TempDir()
				sc, err := meta.NewSideCar(sidecarDir)
				if err != nil {
					t.Fatal(err)
				}
				p, err := New(t.TempDir(), sc, PosixOpts{
					AbsolutePaths:      true,
					NewDirPerm:         0o755,
					SideCarDir:         sidecarDir,
					SequentialReadHint: tc.hint,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(p.Shutdown)
				createTestBucket(t, p, bucket)

				// Write a sparse 32 MiB file directly in the bucket so we don't
				// spend test time copying 32 MiB of zeros through PutObject.
				objPath := p.ObjectPath(bucket, key)
				createSparseFile(objPath, fileSize)

				calls, fakeErr = 0, nil
				in := &s3.GetObjectInput{Bucket: &bucket, Key: &key}
				if tc.byteRange != "" {
					in.Range = aws.String(tc.byteRange)
				}
				out, err := p.GetObject(ctx, in)
				if err != nil {
					t.Fatalf("GetObject: %v", err)
				}
				defer out.Body.Close()

				if calls != tc.wantCalls {
					t.Fatalf("fadvise calls = %d, want %d", calls, tc.wantCalls)
				}
				_, isFile := out.Body.(*os.File)
				if isFile != tc.wantBareOSFile {
					t.Fatalf("body is *os.File = %v (type %T), want %v", isFile, out.Body, tc.wantBareOSFile)
				}
			})
		}
	})
}

func TestSequentialReadHintRealSyscall(t *testing.T) {
	path := filepath.Join(t.TempDir(), "real.bin")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(sequentialReadHintMinSize); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := openDataRead(path, false)
	if err != nil {
		t.Fatal(err)
	}
	body, err := buildGetObjectBody(rf, path, 0, sequentialReadHintMinSize, sequentialReadHintMinSize, false, defaultIOBufferSize, true)
	if err != nil {
		rf.Close()
		t.Fatalf("buildGetObjectBody: %v", err)
	}
	defer body.Close()

	if _, ok := body.(*os.File); !ok {
		t.Fatalf("body type = %T, want *os.File", body)
	}
}
