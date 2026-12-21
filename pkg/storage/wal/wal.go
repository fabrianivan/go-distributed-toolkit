package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var (
	ErrCorruptRecord = errors.New("wal: corrupt log record detected")
)

type Record struct {
	Index uint64
	Type  uint16
	Data  []byte
}

type WAL struct {
	mu      sync.Mutex
	file    *os.File
	lastIdx uint64
}

func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	w := &WAL{file: f}
	// Recover the last index so appends after a reopen continue the
	// sequence instead of starting again at 1.
	if err := w.Scan(func(Record) error { return nil }); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

func (w *WAL) Append(recType uint16, data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.lastIdx++
	idx := w.lastIdx

	// Record wire format:
	// [8 bytes: Index] [2 bytes: Type] [4 bytes: Length] [Length bytes: Data] [4 bytes: CRC32]
	header := make([]byte, 14)
	binary.BigEndian.PutUint64(header[0:8], idx)
	binary.BigEndian.PutUint16(header[8:10], recType)
	binary.BigEndian.PutUint32(header[10:14], uint32(len(data)))

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(header)
	_, _ = hasher.Write(data)
	checksum := hasher.Sum32()

	trailer := make([]byte, 4)
	binary.BigEndian.PutUint32(trailer, checksum)

	if _, err := w.file.Write(header); err != nil {
		return 0, err
	}
	if _, err := w.file.Write(data); err != nil {
		return 0, err
	}
	if _, err := w.file.Write(trailer); err != nil {
		return 0, err
	}

	return idx, w.file.Sync()
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

func (w *WAL) Scan(fn func(rec Record) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	header := make([]byte, 14)
	for {
		_, err := io.ReadFull(w.file, header)
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return err
		}

		idx := binary.BigEndian.Uint64(header[0:8])
		recType := binary.BigEndian.Uint16(header[8:10])
		dataLen := binary.BigEndian.Uint32(header[10:14])

		data := make([]byte, dataLen)
		if _, err := io.ReadFull(w.file, data); err != nil {
			return ErrCorruptRecord
		}

		var trailer [4]byte
		if _, err := io.ReadFull(w.file, trailer[:]); err != nil {
			return ErrCorruptRecord
		}
		expectedCrc := binary.BigEndian.Uint32(trailer[:])

		hasher := crc32.NewIEEE()
		_, _ = hasher.Write(header)
		_, _ = hasher.Write(data)
		if hasher.Sum32() != expectedCrc {
			return ErrCorruptRecord
		}

		if err := fn(Record{Index: idx, Type: recType, Data: data}); err != nil {
			return err
		}
		w.lastIdx = idx
	}

	return nil
}
