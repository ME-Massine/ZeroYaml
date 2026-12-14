package sandbox

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type artifactSinkStub struct {
	chunks   [][]byte
	complete bool
	fail     bool
}

func (s *artifactSinkStub) UploadArtifact(_ context.Context, _ string, _ int64, b []byte, complete bool) error {
	if s.fail {
		return errors.New("refused")
	}
	s.chunks = append(s.chunks, append([]byte(nil), b...))
	s.complete = complete
	return nil
}
func TestArtifactWriterPreservesBinaryChunksAndBounds(t *testing.T) {
	sink := &artifactSinkStub{}
	w := &artifactWriter{ctx: context.Background(), sink: sink, job: "job"}
	data := bytes.Repeat([]byte{0, 255, 1}, 3000)
	n, err := w.Write(data)
	if err == nil {
		err = w.flush()
	}
	if err != nil || n != len(data) || w.offset != int64(n) {
		t.Fatalf("write: %d %v", n, err)
	}
	if !bytes.Equal(bytes.Join(sink.chunks, nil), data) || sink.complete {
		t.Fatal("data changed or prematurely published")
	}
	w.offset = 100 << 20
	if _, err = w.Write([]byte{1}); err == nil {
		t.Fatal("size bound missing")
	}
	sink.fail = true
	w.offset = 0
	w.pending = nil
	_, err = w.Write([]byte{1})
	if err == nil {
		err = w.flush()
	}
	if err == nil || w.offset != 0 {
		t.Fatal("failed upload advanced")
	}
}

func TestDockerExecutionCapturesArtifactBeforeCleanup(t *testing.T) {
	root, revision := newDockerTestRepository(t)
	for _, code := range []string{"0", "7"} {
		sink := &artifactSinkStub{}
		executor := New("docker", slog.Default(), nil, 5*time.Second).WithArtifacts("docker", sink, 5*time.Second)
		spec := newDockerTestSpec(t, root, revision, 2*time.Minute, ".", "sh", "-c", "mkdir artifacts; printf output > artifacts/result.txt; exit "+code)
		result := executor.Run(context.Background(), spec)
		if result.ExitCode == nil {
			t.Fatalf("no command outcome: %+v", result)
		}
		if !sink.complete {
			t.Fatal("bundle not published")
		}
		archive := tar.NewReader(bytes.NewReader(bytes.Join(sink.chunks, nil)))
		found := false
		for {
			header, err := archive.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if header.Typeflag == tar.TypeReg {
				data, err := io.ReadAll(archive)
				if err != nil {
					t.Fatal(err)
				}
				if string(data) == "output" {
					found = true
				}
			}
		}
		if !found {
			t.Fatal("artifact missing from archive")
		}
		assertNoDockerResourcesRemain(t, result.ExecutionID)
	}
}

func TestArtifactWriterBatchesSmallWrites(t *testing.T) {
	sink := &artifactSinkStub{}
	w := &artifactWriter{ctx: context.Background(), sink: sink, job: "job"}
	for i := 0; i < 100; i++ {
		if _, err := w.Write(make([]byte, 32768)); err != nil {
			t.Fatal(err)
		}
	}
	if len(sink.chunks) != 50 {
		t.Fatalf("got %d RPCs, want 50", len(sink.chunks))
	}
	for _, chunk := range sink.chunks {
		if len(chunk) != 65536 {
			t.Fatal("partial chunk sent before EOF")
		}
	}
}

func TestArtifactCaptureLogsSkipAndSafeRPCCode(t *testing.T) {
	var logs bytes.Buffer
	s := New("docker", slog.New(slog.NewTextHandler(&logs, nil)), nil, 5*time.Second)
	calls := 0
	s.artifactCopy = func(context.Context, string, string) error {
		calls++
		return status.Error(codes.ResourceExhausted, "raw remote message")
	}
	short, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.collectArtifacts(short, "container", "short")
	s.collectArtifacts(context.Background(), "container", "full")
	got := logs.String()
	if calls != 1 || !strings.Contains(got, "capture skipped") ||
		!strings.Contains(got, "job_id=short") || !strings.Contains(got, "job_id=full") ||
		!strings.Contains(got, "grpc_code=ResourceExhausted") || strings.Contains(got, "raw remote message") {
		t.Fatalf("calls = %d, logs = %s", calls, got)
	}
}

func TestArtifactRootGateRejectsNonDirectoryBeforeUploading(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header tar.Header
		valid  bool
	}{
		{"directory", tar.Header{Name: "artifacts/", Typeflag: tar.TypeDir, Mode: 0755}, true},
		{"link", tar.Header{Name: "artifacts", Typeflag: tar.TypeSymlink, Linkname: "sample"}, false},
		{"file", tar.Header{Name: "artifacts", Typeflag: tar.TypeReg, Mode: 0644}, false},
		{"wrong directory", tar.Header{Name: "sample/", Typeflag: tar.TypeDir, Mode: 0755}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw, out bytes.Buffer
			archive := tar.NewWriter(&raw)
			if err := archive.WriteHeader(&tc.header); err != nil {
				t.Fatal(err)
			}
			if err := archive.Close(); err != nil {
				t.Fatal(err)
			}
			gate := &artifactRootWriter{destination: &out}
			for offset := 0; offset < raw.Len(); {
				end := min(offset+57, raw.Len())
				n, err := gate.Write(raw.Bytes()[offset:end])
				if err != nil {
					if tc.valid || !errors.Is(err, errArtifactRoot) {
						t.Fatal(err)
					}
					break
				}
				offset += n
			}
			if gate.validated != tc.valid || (tc.valid && !bytes.Equal(raw.Bytes(), out.Bytes())) || (!tc.valid && out.Len() != 0) {
				t.Fatalf("validated=%v output=%d", gate.validated, out.Len())
			}
		})
	}
}

func TestDockerExecutionRejectsNonDirectoryArtifactRoot(t *testing.T) {
	root, revision := newDockerTestRepository(t)
	for _, command := range []string{"mkdir sample; printf test > sample/result.txt; ln -s sample artifacts", "printf test > artifacts"} {
		sink := &artifactSinkStub{}
		executor := New("docker", slog.Default(), nil, 5*time.Second).WithArtifacts("docker", sink, 5*time.Second)
		spec := newDockerTestSpec(t, root, revision, 2*time.Minute, ".", "sh", "-c", command)
		result := executor.Run(context.Background(), spec)
		if result.Outcome != OutcomeSucceeded || sink.complete || len(sink.chunks) != 0 {
			t.Fatalf("result=%+v chunks=%d complete=%v", result, len(sink.chunks), sink.complete)
		}
		assertNoDockerResourcesRemain(t, result.ExecutionID)
	}
}

type artifactSinkFunc func(context.Context, string, int64, []byte, bool) error

func (f artifactSinkFunc) UploadArtifact(ctx context.Context, job string, offset int64, data []byte, complete bool) error {
	return f(ctx, job, offset, data, complete)
}

// A real subprocess writes one complete upload chunk and a little more,
// then exits. The unread tail fits in the pipe while the sink is occupied.
func TestArtifactCopyProcess(t *testing.T) {
	switch os.Getenv("ZEROYAML_TEST_ARTIFACT_COPY") {
	case "archive":
		if _, err := os.Stdout.Write(testArtifactArchive(t)); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	case "stall":
		time.Sleep(time.Minute)
		os.Exit(0)
	case "missing":
		_, _ = io.WriteString(os.Stderr, "Error response from daemon: Could not find the file /workspace/artifacts in container example")
		os.Exit(1)
	}
}

func testArtifactArchive(t *testing.T) []byte {
	t.Helper()
	var raw bytes.Buffer
	archive := tar.NewWriter(&raw)
	payload := bytes.Repeat([]byte{42}, 63<<10)
	for _, header := range []*tar.Header{
		{Name: "artifacts/", Mode: 0755, Typeflag: tar.TypeDir},
		{Name: "artifacts/result", Mode: 0644, Typeflag: tar.TypeReg, Size: int64(len(payload))},
	} {
		if err := archive.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := archive.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	return raw.Bytes()
}

func artifactTestCommand(ctx context.Context, mode string) *exec.Cmd {
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestArtifactCopyProcess$")
	command.Env = append(os.Environ(), "ZEROYAML_TEST_ARTIFACT_COPY="+mode)
	command.WaitDelay = commandWaitDelay
	return command
}

func TestArtifactCopyDrainsSlowSinkAfterProcessExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	var data bytes.Buffer
	complete := false
	sink := artifactSinkFunc(func(ctx context.Context, _ string, offset int64, chunk []byte, published bool) error {
		if data.Len() == 0 && !published {
			timer := time.NewTimer(commandWaitDelay + 300*time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if offset != int64(data.Len()) || complete {
			t.Fatalf("offset=%d complete=%v", offset, complete)
		}
		complete = published
		_, err := data.Write(chunk)
		return err
	})
	err := copyArtifact(ctx, func(ctx context.Context) *exec.Cmd { return artifactTestCommand(ctx, "archive") }, sink, "job")
	if err != nil || !complete || !bytes.Equal(data.Bytes(), testArtifactArchive(t)) {
		t.Fatalf("copy err=%v complete=%v bytes=%d", err, complete, data.Len())
	}
}

func TestArtifactCopyMissingDirectoryIsNotWarned(t *testing.T) {
	var logs bytes.Buffer
	s := New("docker", slog.New(slog.NewTextHandler(&logs, nil)), nil, 5*time.Second)
	// Use the real process entry point without a shortened job deadline,
	// which would skip the capture before Docker is called.
	s.artifactCopy = func(ctx context.Context, _, job string) error {
		err := copyArtifact(ctx, func(ctx context.Context) *exec.Cmd { return artifactTestCommand(ctx, "missing") }, &artifactSinkStub{}, job)
		if !errors.Is(err, errArtifactMissing) {
			t.Fatalf("missing directory: %v", err)
		}
		return err
	}
	s.collectArtifacts(context.Background(), "container", "job")
	if logs.Len() != 0 {
		t.Fatalf("unexpected log: %s", logs.String())
	}
}

func TestArtifactCopyCancelsStalledStdout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	sink := &artifactSinkStub{}
	err := copyArtifact(ctx, func(ctx context.Context) *exec.Cmd { return artifactTestCommand(ctx, "stall") }, sink, "job")
	if !errors.Is(err, context.DeadlineExceeded) || sink.complete || len(sink.chunks) != 0 {
		t.Fatalf("err=%v complete=%v chunks=%d", err, sink.complete, len(sink.chunks))
	}
}
