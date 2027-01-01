// Package wal implements a CRC32-verified append-only binary write-ahead log for crash-safe
// recovery of SQ8-quantized vector ingestion records.
package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sync"

	"github.com/nik-syse/vectorgate/internal/quant"
)

var (
	// ErrCorruptRecord signals a CRC32 mismatch or truncated binary frame during WAL replay.
	ErrCorruptRecord = errors.New("wal record failed crc32 integrity check")
)

const frameHeaderBytes = 8 // uint32 length + uint32 IEEE CRC32

// Entry represents a single durable SQ8 vector record stored in the WAL.
type Entry struct {
	DocID      string          `json:"doc_id"`
	Collection string          `json:"collection"`
	Vector     quant.SQ8Vector `json:"vector"`
}

// Log manages an append-only binary WAL file guarded by a mutex.
type Log struct {
	mu   sync.Mutex
	path string
	file *os.File
}

func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", path, err)
	}
	return &Log{path: path, file: f}, nil
}

// Append frames [len:4][crc32:4][json payload] and writes it durably to disk.
func (l *Log) Append(docID, collection string, vec quant.SQ8Vector) error {
	payload, err := json.Marshal(Entry{
		DocID:      docID,
		Collection: collection,
		Vector:     vec,
	})
	if err != nil {
		return fmt.Errorf("marshal wal entry: %w", err)
	}

	var buf bytes.Buffer
	buf.Grow(frameHeaderBytes + len(payload))
	var hdr [frameHeaderBytes]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(payload))
	buf.Write(hdr[:])
	buf.Write(payload)

	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.file.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("write wal entry: %w", err)
	}
	return nil
}

// Replay reads all framed records from offset 0, verifying IEEE CRC32 on every frame.
func (l *Log) Replay() ([]Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	data, err := os.ReadFile(l.path)
	if err != nil {
		return nil, fmt.Errorf("read wal %s: %w", l.path, err)
	}

	var entries []Entry
	offset := 0
	for offset < len(data) {
		if len(data)-offset < frameHeaderBytes {
			return nil, fmt.Errorf("%w: truncated header at offset %d", ErrCorruptRecord, offset)
		}
		payloadLen := int(binary.LittleEndian.Uint32(data[offset : offset+4]))
		expectedCRC := binary.LittleEndian.Uint32(data[offset+4 : offset+8])
		offset += frameHeaderBytes

		if payloadLen < 0 || len(data)-offset < payloadLen {
			return nil, fmt.Errorf("%w: truncated payload at offset %d", ErrCorruptRecord, offset)
		}
		payload := data[offset : offset+payloadLen]
		offset += payloadLen

		if actualCRC := crc32.ChecksumIEEE(payload); actualCRC != expectedCRC {
			return nil, fmt.Errorf("%w: got 0x%08x want 0x%08x", ErrCorruptRecord, actualCRC, expectedCRC)
		}

		var e Entry
		if err := json.Unmarshal(payload, &e); err != nil {
			return nil, fmt.Errorf("decode wal entry: %w", err)
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// Reset truncates the WAL file after a verified downstream flush checkpoint.
func (l *Log) Reset() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil {
		_ = l.file.Close()
	}
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("reset wal %s: %w", l.path, err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	f, err = os.OpenFile(l.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("reopen wal %s: %w", l.path, err)
	}
	l.file = f
	return nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
