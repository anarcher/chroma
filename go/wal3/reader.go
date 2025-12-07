package wal3

import (
	"context"
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go/reader"
)

// Limits controls how much data to read.
type Limits struct {
	// MaxFiles is the maximum number of fragment files to read.
	MaxFiles int

	// MaxBytes is the maximum number of bytes to read.
	MaxBytes uint64

	// MaxRecords is the maximum number of records to read.
	MaxRecords uint64
}

// DefaultLimits returns default read limits.
func DefaultLimits() Limits {
	return Limits{
		MaxFiles:   100,
		MaxBytes:   100 * 1024 * 1024, // 100MB
		MaxRecords: 100000,
	}
}

// LogReader provides read access to a log.
type LogReader struct {
	options LogReaderOptions
	bucket  objstore.Bucket
	prefix  string

	// Cached manifest
	manifest *Manifest
	etag     string
}

// LogReaderConfig configures a LogReader.
type LogReaderConfig struct {
	Options LogReaderOptions
	Bucket  objstore.Bucket
	Prefix  string
}

// NewLogReader creates a new log reader.
func NewLogReader(cfg LogReaderConfig) *LogReader {
	return &LogReader{
		options: cfg.Options,
		bucket:  cfg.Bucket,
		prefix:  cfg.Prefix,
	}
}

// Open opens the log for reading.
func (lr *LogReader) Open(ctx context.Context) error {
	store := NewManifestStore(lr.bucket, lr.prefix, lr.options.Throttle)
	manifest, etag, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if manifest == nil {
		return ErrUninitializedLog
	}

	lr.manifest = manifest
	lr.etag = etag
	return nil
}

// Manifest returns the current manifest.
func (lr *LogReader) Manifest() (*Manifest, error) {
	if lr.manifest == nil {
		return nil, ErrUninitializedLog
	}
	return lr.manifest, nil
}

// ManifestAndETag returns the current manifest and its ETag.
func (lr *LogReader) ManifestAndETag() (*Manifest, string, error) {
	if lr.manifest == nil {
		return nil, "", ErrUninitializedLog
	}
	return lr.manifest, lr.etag, nil
}

// Refresh reloads the manifest from storage.
func (lr *LogReader) Refresh(ctx context.Context) error {
	return lr.Open(ctx)
}

// OldestTimestamp returns the oldest log position in the log.
func (lr *LogReader) OldestTimestamp() (LogPosition, error) {
	if lr.manifest == nil {
		return LogPosition{}, ErrUninitializedLog
	}
	return lr.manifest.OldestTimestamp(), nil
}

// NextWriteTimestamp returns the position of the next record to be written.
func (lr *LogReader) NextWriteTimestamp() (LogPosition, error) {
	if lr.manifest == nil {
		return LogPosition{}, ErrUninitializedLog
	}
	return lr.manifest.NextWriteTimestamp(), nil
}

// Scan returns fragments that should be read starting from the given position.
func (lr *LogReader) Scan(ctx context.Context, from LogPosition, limits Limits) ([]Fragment, error) {
	if lr.manifest == nil {
		return nil, ErrUninitializedLog
	}

	var result []Fragment
	var totalBytes uint64
	var totalRecords uint64

	// First, check snapshots for fragments
	for _, snap := range lr.manifest.Snapshots {
		if snap.Limit.Offset <= from.Offset {
			continue // Skip snapshots entirely before our position
		}
		if snap.Start.Offset >= from.Offset {
			// This snapshot might contain relevant fragments
			fragments, err := lr.scanSnapshot(ctx, &snap, from, limits)
			if err != nil {
				return nil, err
			}
			for _, f := range fragments {
				if len(result) >= limits.MaxFiles {
					return result, nil
				}
				if totalBytes >= limits.MaxBytes {
					return result, nil
				}
				if totalRecords >= limits.MaxRecords {
					return result, nil
				}
				result = append(result, f)
				totalBytes += f.NumBytes
				totalRecords += f.Limit.Offset - f.Start.Offset
			}
		}
	}

	// Then add direct fragments
	for _, frag := range lr.manifest.Fragments {
		if len(result) >= limits.MaxFiles {
			break
		}
		if totalBytes >= limits.MaxBytes {
			break
		}
		if totalRecords >= limits.MaxRecords {
			break
		}

		if frag.Limit.Offset <= from.Offset {
			continue // Skip fragments entirely before our position
		}

		result = append(result, frag)
		totalBytes += frag.NumBytes
		totalRecords += frag.Limit.Offset - frag.Start.Offset
	}

	return result, nil
}

func (lr *LogReader) scanSnapshot(ctx context.Context, pointer *SnapshotPointer, from LogPosition, limits Limits) ([]Fragment, error) {
	// Load the snapshot
	snapshotStore := NewSnapshotStore(lr.bucket, lr.prefix, lr.options.Throttle)
	snapshot, err := snapshotStore.Load(ctx, pointer)
	if err != nil {
		return nil, err
	}
	if snapshot == nil {
		return nil, &CorruptManifestError{Message: fmt.Sprintf("missing snapshot: %s", pointer.PathToSnapshot)}
	}

	var result []Fragment

	// Recursively scan child snapshots
	for _, childSnap := range snapshot.Snapshots {
		if childSnap.Limit.Offset <= from.Offset {
			continue
		}
		fragments, err := lr.scanSnapshot(ctx, &childSnap, from, limits)
		if err != nil {
			return nil, err
		}
		result = append(result, fragments...)
	}

	// Add direct fragments from this snapshot
	for _, frag := range snapshot.Fragments {
		if frag.Limit.Offset <= from.Offset {
			continue
		}
		result = append(result, frag)
	}

	return result, nil
}

// Record represents a single record read from a fragment.
type Record struct {
	Offset      uint64
	TimestampUs uint64
	Body        []byte
}

// ReadFragment reads all records from a fragment.
func (lr *LogReader) ReadFragment(ctx context.Context, seqNo FragmentSeqNo) ([]Record, error) {
	path := PrefixedFragmentPath(lr.prefix, seqNo)

	// Get the fragment data
	r, err := lr.bucket.Get(ctx, path)
	if err != nil {
		if lr.bucket.IsObjNotFoundErr(err) {
			return nil, ErrGarbageCollected
		}
		return nil, err
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}

	// Parse parquet
	fw := buffer.NewBufferFileFromBytes(data)
	pr, err := reader.NewParquetReader(fw, new(ParquetRecord), 4)
	if err != nil {
		return nil, &CorruptFragmentError{Message: err.Error()}
	}
	defer pr.ReadStop()

	numRows := int(pr.GetNumRows())
	records := make([]Record, 0, numRows)

	for i := 0; i < numRows; i++ {
		parquetRecords := make([]ParquetRecord, 1)
		if err := pr.Read(&parquetRecords); err != nil {
			if err == io.EOF {
				break
			}
			return nil, &CorruptFragmentError{Message: err.Error()}
		}

		for _, rec := range parquetRecords {
			records = append(records, Record{
				Offset:      rec.Offset,
				TimestampUs: rec.TimestampUs,
				Body:        rec.Body,
			})
		}
	}

	return records, nil
}

// ReadFragmentByPath reads all records from a fragment by its path.
func (lr *LogReader) ReadFragmentByPath(ctx context.Context, path string) ([]Record, error) {
	seqNo, err := ParseFragmentPath(path)
	if err != nil {
		return nil, err
	}
	return lr.ReadFragment(ctx, seqNo)
}

// ReadFromPosition reads records starting from a specific position.
func (lr *LogReader) ReadFromPosition(ctx context.Context, from LogPosition, limits Limits) ([]Record, error) {
	fragments, err := lr.Scan(ctx, from, limits)
	if err != nil {
		return nil, err
	}

	var records []Record
	for _, frag := range fragments {
		fragRecords, err := lr.ReadFragment(ctx, frag.SeqNo)
		if err != nil {
			return nil, err
		}

		for _, rec := range fragRecords {
			if rec.Offset >= from.Offset {
				records = append(records, rec)
				if uint64(len(records)) >= limits.MaxRecords {
					return records, nil
				}
			}
		}
	}

	return records, nil
}

// Verify verifies the manifest against object storage.
func (lr *LogReader) Verify(ctx context.Context) (bool, error) {
	if lr.manifest == nil {
		return false, ErrUninitializedLog
	}

	// Check the manifest ETag
	store := NewManifestStore(lr.bucket, lr.prefix, lr.options.Throttle)
	currentManifest, currentETag, err := store.Load(ctx)
	if err != nil {
		return false, err
	}
	if currentManifest == nil {
		return false, ErrUninitializedLog
	}

	return currentETag == lr.etag, nil
}
