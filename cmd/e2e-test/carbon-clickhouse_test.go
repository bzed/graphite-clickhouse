package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func touch(t *testing.T, p string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(t, os.WriteFile(p, nil, 0o644))
}

func TestPendingChunks(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []string{"default.100", "default.200.lz4", "sub/default.150", "default.300", "other.txt", "default.abc"} {
		touch(t, filepath.Join(dir, n))
	}

	got, err := pendingChunks(dir, time.Unix(0, 250))
	require.NoError(t, err)
	assert.Equal(t, []string{
		filepath.Join(dir, "default.100"),
		filepath.Join(dir, "default.200.lz4"),
		filepath.Join(dir, "sub", "default.150"),
	}, got)

	got, err = pendingChunks(filepath.Join(dir, "missing"), time.Unix(0, 250))
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestWaitUploaded(t *testing.T) {
	dir := t.TempDir()
	c := &CarbonClickhouse{storeDir: dir}
	f := filepath.Join(dir, "data", "default.100")
	touch(t, f)

	go func() {
		time.Sleep(300 * time.Millisecond)
		_ = os.Remove(f)
	}()

	require.NoError(t, c.WaitUploaded(time.Unix(0, 250), 5*time.Second))

	touch(t, f)
	err := c.WaitUploaded(time.Unix(0, 250), 300*time.Millisecond)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.100")
}

func TestWaitUploadedLatencyWindow(t *testing.T) {
	old := uploadPipelineLatency
	uploadPipelineLatency = 200 * time.Millisecond

	t.Cleanup(func() { uploadPipelineLatency = old })

	dir := t.TempDir()
	c := &CarbonClickhouse{storeDir: dir}
	sent := time.Now()
	// chunk created after sent, but within the pipeline latency window
	f := filepath.Join(dir, "data", "default."+strconv.FormatInt(sent.Add(50*time.Millisecond).UnixNano(), 10))
	touch(t, f)

	err := c.WaitUploaded(sent, 400*time.Millisecond)
	require.Error(t, err)
	assert.Contains(t, err.Error(), filepath.Base(f))

	require.NoError(t, os.Remove(f))
	require.NoError(t, c.WaitUploaded(sent, time.Second))
}
