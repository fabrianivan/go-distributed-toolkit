package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALAppendAndScan(t *testing.T) {
	tmpDir := t.TempDir()
	logPath := filepath.Join(tmpDir, "commit.wal")

	log, err := Open(logPath)
	if err != nil {
		t.Fatalf("failed to open WAL: %v", err)
	}

	idx1, err := log.Append(1, []byte("commit transaction 101"))
	if err != nil || idx1 != 1 {
		t.Fatalf("failed to append idx1: %v", err)
	}

	idx2, err := log.Append(2, []byte("commit transaction 102"))
	if err != nil || idx2 != 2 {
		t.Fatalf("failed to append idx2: %v", err)
	}

	var scanned []Record
	err = log.Scan(func(r Record) error {
		scanned = append(scanned, r)
		return nil
	})
	if err != nil {
		t.Fatalf("scan error: %v", err)
	}

	if len(scanned) != 2 {
		t.Fatalf("expected 2 records, got %d", len(scanned))
	}
	if string(scanned[0].Data) != "commit transaction 101" {
		t.Fatalf("data mismatch on record 0")
	}

	_ = log.Close()
	_ = os.Remove(logPath)
}

func TestWALReopenContinuesIndex(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "commit.wal")

	w, err := Open(logPath)
	if err != nil {
		t.Fatalf("failed to open WAL: %v", err)
	}
	if _, err := w.Append(1, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(1, []byte("b")); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()

	w, err = Open(logPath)
	if err != nil {
		t.Fatalf("failed to reopen WAL: %v", err)
	}
	defer w.Close()
	idx, err := w.Append(1, []byte("c"))
	if err != nil {
		t.Fatal(err)
	}
	if idx != 3 {
		t.Fatalf("expected index 3 after reopen, got %d", idx)
	}
}
