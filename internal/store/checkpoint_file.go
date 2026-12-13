package store

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// checkpointMagic starts every snapshot file. It is followed by the format
// version (uint32), the payload length (uint64), the payload's SHA-256 and
// the gob-encoded Checkpoint.
const checkpointMagic = "ACCUGATE-SNAPSHOT\n"

const checkpointHeader = len(checkpointMagic) + 4 + 8 + sha256.Size

// EncodeCheckpoint writes a checkpoint in the snapshot file format.
func EncodeCheckpoint(w io.Writer, cp *Checkpoint) (int64, error) {
	var payload bytes.Buffer
	if err := gob.NewEncoder(&payload).Encode(cp); err != nil {
		return 0, fmt.Errorf("encode snapshot: %w", err)
	}
	header := make([]byte, 0, checkpointHeader)
	header = append(header, checkpointMagic...)
	header = binary.BigEndian.AppendUint32(header, uint32(cp.Version))    //nolint:gosec // a small format version
	header = binary.BigEndian.AppendUint64(header, uint64(payload.Len())) //nolint:gosec // a buffer length is never negative
	sum := sha256.Sum256(payload.Bytes())
	header = append(header, sum[:]...)
	if _, err := w.Write(header); err != nil {
		return 0, err
	}
	n, err := payload.WriteTo(w)
	return int64(len(header)) + n, err
}

// DecodeCheckpoint reads a snapshot of at most maxBytes, verifying its
// version, length and checksum before decoding anything.
func DecodeCheckpoint(r io.Reader, maxBytes int64) (*Checkpoint, error) {
	header := make([]byte, checkpointHeader)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, fmt.Errorf("read header: %w: %w", err, ErrCheckpoint)
	}
	if string(header[:len(checkpointMagic)]) != checkpointMagic {
		return nil, fmt.Errorf("not an AccuGate snapshot: %w", ErrCheckpoint)
	}
	rest := header[len(checkpointMagic):]
	if version := binary.BigEndian.Uint32(rest); version != CheckpointVersion {
		return nil, fmt.Errorf("version %d, want %d: %w", version, CheckpointVersion, ErrCheckpoint)
	}
	size := binary.BigEndian.Uint64(rest[4:])
	if size > uint64(maxBytes) { //nolint:gosec // maxBytes is positive
		return nil, fmt.Errorf("payload of %d bytes exceeds the %d byte limit: %w", size, maxBytes, ErrCheckpoint)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, fmt.Errorf("read payload: %w: %w", err, ErrCheckpoint)
	}
	if extra, _ := r.Read(make([]byte, 1)); extra != 0 {
		return nil, fmt.Errorf("trailing bytes after the payload: %w", ErrCheckpoint)
	}
	if sum := sha256.Sum256(payload); !bytes.Equal(sum[:], rest[12:]) {
		return nil, fmt.Errorf("checksum mismatch: %w", ErrCheckpoint)
	}
	var cp Checkpoint
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&cp); err != nil {
		return nil, fmt.Errorf("decode: %w: %w", err, ErrCheckpoint)
	}
	return &cp, nil
}

// WriteCheckpointFile replaces path with the checkpoint atomically: it writes
// a temporary file in the same directory with owner-only permissions, syncs
// it, renames it over path and syncs the directory. On any error path keeps
// its previous content and the temporary file is removed.
func WriteCheckpointFile(path string, cp *Checkpoint) (size int64, err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return 0, fmt.Errorf("create temporary snapshot: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return 0, err
	}
	buffered := bufio.NewWriter(tmp)
	if size, err = EncodeCheckpoint(buffered, cp); err != nil {
		return 0, fmt.Errorf("write snapshot: %w", err)
	}
	if err := buffered.Flush(); err != nil {
		return 0, fmt.Errorf("write snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return 0, fmt.Errorf("sync snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return 0, fmt.Errorf("close snapshot: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return 0, fmt.Errorf("replace snapshot: %w", err)
	}
	if d, err := os.Open(dir); err == nil { //nolint:gosec // the operator chooses the snapshot directory
		syncErr := d.Sync()
		closeErr := d.Close()
		if err := errors.Join(syncErr, closeErr); err != nil {
			return size, fmt.Errorf("sync snapshot directory: %w", err)
		}
	}
	return size, nil
}

// ReadCheckpointFile reads a snapshot file. A missing file returns an error
// that wraps os.ErrNotExist.
func ReadCheckpointFile(path string, maxBytes int64) (*Checkpoint, error) {
	f, err := os.Open(path) //nolint:gosec // the operator chooses the snapshot path
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return DecodeCheckpoint(bufio.NewReader(f), maxBytes)
}
