package wal3

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/thanos-io/objstore"
	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"
)

// MarkDirty is called after each write to notify external systems.
type MarkDirty func(ctx context.Context, position LogPosition, numRecords int) error

// LogWriter provides write access to a log.
type LogWriter struct {
	options   LogWriterOptions
	bucket    objstore.Bucket
	prefix    string
	writerID  string
	markDirty MarkDirty

	mu       sync.Mutex
	manifest *Manifest
	etag     string
	closed   bool

	// Batch management
	batchMu      sync.Mutex
	batchCond    *sync.Cond
	pendingBatch []pendingMessage
	batchSize    int
	lastFlush    time.Time
}

type pendingMessage struct {
	data     []byte
	resultCh chan<- writeResult
}

type writeResult struct {
	position LogPosition
	err      error
}

// LogWriterConfig configures a LogWriter.
type LogWriterConfig struct {
	Options   LogWriterOptions
	Bucket    objstore.Bucket
	Prefix    string
	WriterID  string
	MarkDirty MarkDirty
}

// NewLogWriter creates a new log writer.
func NewLogWriter(cfg LogWriterConfig) (*LogWriter, error) {
	lw := &LogWriter{
		options:   cfg.Options,
		bucket:    cfg.Bucket,
		prefix:    cfg.Prefix,
		writerID:  cfg.WriterID,
		markDirty: cfg.MarkDirty,
		lastFlush: time.Now(),
	}
	lw.batchCond = sync.NewCond(&lw.batchMu)

	return lw, nil
}

// Initialize initializes a new empty log.
func (lw *LogWriter) Initialize(ctx context.Context) error {
	store := NewManifestStore(lw.bucket, lw.prefix, lw.options.ThrottleManifest)
	return store.Initialize(ctx, lw.writerID)
}

// Open opens an existing log.
func (lw *LogWriter) Open(ctx context.Context) error {
	store := NewManifestStore(lw.bucket, lw.prefix, lw.options.ThrottleManifest)
	manifest, etag, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if manifest == nil {
		return ErrUninitializedLog
	}

	lw.mu.Lock()
	defer lw.mu.Unlock()

	lw.manifest = manifest
	lw.etag = etag
	return nil
}

// OpenOrInitialize opens the log, initializing it if necessary.
func (lw *LogWriter) OpenOrInitialize(ctx context.Context) error {
	err := lw.Open(ctx)
	if err == ErrUninitializedLog {
		if initErr := lw.Initialize(ctx); initErr != nil && initErr != ErrAlreadyInitialized {
			return initErr
		}
		return lw.Open(ctx)
	}
	return err
}

// Append appends a single message to the log.
func (lw *LogWriter) Append(ctx context.Context, message []byte) (LogPosition, error) {
	positions, err := lw.AppendMany(ctx, [][]byte{message})
	if err != nil {
		return LogPosition{}, err
	}
	return positions, nil
}

// AppendMany appends multiple messages to the log.
func (lw *LogWriter) AppendMany(ctx context.Context, messages [][]byte) (LogPosition, error) {
	if len(messages) == 0 {
		return LogPosition{}, ErrEmptyBatch
	}

	lw.mu.Lock()
	if lw.closed {
		lw.mu.Unlock()
		return LogPosition{}, ErrLogClosed
	}
	if lw.manifest == nil {
		lw.mu.Unlock()
		return LogPosition{}, ErrUninitializedLog
	}

	// Get next positions
	seqNo, ok := lw.manifest.NextFragmentSeqNo()
	if !ok {
		lw.mu.Unlock()
		return LogPosition{}, ErrLogFull
	}
	logPosition := lw.manifest.NextWriteTimestamp()
	currentManifest := lw.manifest
	currentETag := lw.etag
	lw.mu.Unlock()

	// Upload the fragment
	path, checksum, numBytes, err := lw.uploadParquet(ctx, seqNo, logPosition, messages)
	if err != nil {
		return LogPosition{}, err
	}

	// Create fragment
	fragment := Fragment{
		Path:     path,
		SeqNo:    seqNo,
		Start:    logPosition,
		Limit:    logPosition.Add(uint64(len(messages))),
		NumBytes: uint64(numBytes),
		Checksum: checksum,
	}

	// Apply fragment to manifest
	lw.mu.Lock()
	defer lw.mu.Unlock()

	if !currentManifest.CanApplyFragment(&fragment) {
		return LogPosition{}, ErrLogContentionRetry
	}

	newManifest := *currentManifest
	newManifest.ApplyFragment(fragment)

	// Generate snapshot if needed
	snapshot := newManifest.GenerateSnapshot(lw.options.SnapshotManifest, lw.writerID)
	if snapshot != nil {
		snapshotStore := NewSnapshotStore(lw.bucket, lw.prefix, lw.options.ThrottleManifest)
		if _, err := snapshotStore.Install(ctx, snapshot); err != nil {
			return LogPosition{}, err
		}
		if err := newManifest.ApplySnapshot(snapshot); err != nil {
			return LogPosition{}, err
		}
	}

	// Install the new manifest
	store := NewManifestStore(lw.bucket, lw.prefix, lw.options.ThrottleManifest)
	newETag, err := store.Install(ctx, currentManifest, currentETag, &newManifest)
	if err != nil {
		return LogPosition{}, err
	}

	lw.manifest = &newManifest
	lw.etag = newETag

	// Mark dirty
	if lw.markDirty != nil {
		if err := lw.markDirty(ctx, logPosition, len(messages)); err != nil {
			// Log but don't fail - data is already durable
		}
	}

	return logPosition, nil
}

// ParquetRecord represents a record in a parquet file.
type ParquetRecord struct {
	Offset      uint64 `parquet:"name=offset, type=UINT_64"`
	TimestampUs uint64 `parquet:"name=timestamp_us, type=UINT_64"`
	Body        []byte `parquet:"name=body, type=BYTE_ARRAY"`
}

func (lw *LogWriter) uploadParquet(ctx context.Context, seqNo FragmentSeqNo, logPosition LogPosition, messages [][]byte) (string, Setsum, int, error) {
	// Construct the setsum and records
	checksum := NewSetsum()
	epochMicros := uint64(time.Now().UnixMicro())

	records := make([]ParquetRecord, len(messages))
	for i, msg := range messages {
		pos := logPosition.Add(uint64(i))

		// Insert into setsum: offset (big endian) + timestamp (big endian) + body
		offsetBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(offsetBytes, pos.Offset)
		timestampBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(timestampBytes, epochMicros)
		checksum.InsertVectored(offsetBytes, timestampBytes, msg)

		records[i] = ParquetRecord{
			Offset:      pos.Offset,
			TimestampUs: epochMicros,
			Body:        msg,
		}
	}

	// Write to parquet using buffer
	buf := new(bytes.Buffer)
	fw := buffer.NewBufferFileFromBytes(buf.Bytes())

	pw, err := writer.NewParquetWriter(fw, new(ParquetRecord), 4)
	if err != nil {
		return "", Setsum{}, 0, fmt.Errorf("failed to create parquet writer: %w", err)
	}

	pw.CompressionType = parquet.CompressionCodec_SNAPPY

	for _, record := range records {
		if err := pw.Write(record); err != nil {
			return "", Setsum{}, 0, fmt.Errorf("failed to write parquet record: %w", err)
		}
	}

	if err := pw.WriteStop(); err != nil {
		return "", Setsum{}, 0, fmt.Errorf("failed to close parquet writer: %w", err)
	}

	data := fw.Bytes()

	// Upload to object storage
	unprefixedPath := UnprefixedFragmentPath(seqNo)
	path := fmt.Sprintf("%s/%s", lw.prefix, unprefixedPath)

	// Check if fragment already exists (contention)
	exists, err := lw.bucket.Exists(ctx, path)
	if err != nil {
		return "", Setsum{}, 0, err
	}
	if exists {
		return "", Setsum{}, 0, ErrLogContentionFailure
	}

	if err := lw.bucket.Upload(ctx, path, newBytesReader(data)); err != nil {
		return "", Setsum{}, 0, err
	}

	return unprefixedPath, checksum, len(data), nil
}

// Close closes the log writer.
func (lw *LogWriter) Close() error {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.closed = true
	return nil
}

// Manifest returns the current manifest.
func (lw *LogWriter) Manifest() *Manifest {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.manifest
}

// Reader returns a new log reader.
func (lw *LogWriter) Reader(options LogReaderOptions) *LogReader {
	return NewLogReader(LogReaderConfig{
		Options: options,
		Bucket:  lw.bucket,
		Prefix:  lw.prefix,
	})
}

// Cursors returns a new cursor store.
func (lw *LogWriter) Cursors(options CursorStoreOptions) *CursorStore {
	return NewCursorStore(CursorStoreConfig{
		Options:  options,
		Bucket:   lw.bucket,
		Prefix:   lw.prefix,
		WriterID: lw.writerID,
	})
}

// Bootstrap creates a new log with initial data from another source.
func Bootstrap(ctx context.Context, cfg LogWriterConfig, firstRecordOffset LogPosition, messages [][]byte) error {
	bucket := cfg.Bucket
	prefix := cfg.Prefix
	writer := cfg.WriterID

	// Check if manifest already exists
	store := NewManifestStore(bucket, prefix, cfg.Options.ThrottleManifest)
	manifest, _, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if manifest != nil {
		return ErrLogContentionFailure
	}

	if len(messages) > 0 {
		lw := &LogWriter{
			options:  cfg.Options,
			bucket:   bucket,
			prefix:   prefix,
			writerID: writer,
		}

		// Upload fragment
		path, checksum, numBytes, err := lw.uploadParquet(ctx, FragmentSeqNo(1), firstRecordOffset, messages)
		if err != nil {
			return err
		}

		// Create manifest with fragment
		newManifest := NewEmptyManifest(writer)
		newManifest.InitialOffset = &firstRecordOffset

		fragment := Fragment{
			Path:     path,
			SeqNo:    FragmentSeqNo(1),
			Start:    firstRecordOffset,
			Limit:    firstRecordOffset.Add(uint64(len(messages))),
			NumBytes: uint64(numBytes),
			Checksum: checksum,
		}

		if !newManifest.CanApplyFragment(&fragment) {
			return NewInternalError("writer.go", 280)
		}
		newManifest.ApplyFragment(fragment)

		// Install manifest
		if _, err := store.Install(ctx, nil, "", newManifest); err != nil {
			return err
		}

		// Mark dirty
		if cfg.MarkDirty != nil {
			if err := cfg.MarkDirty(ctx, firstRecordOffset, len(messages)); err != nil {
				return err
			}
		}
	} else {
		// Empty bootstrap
		newManifest := NewEmptyManifest("bootstrap")
		newManifest.InitialOffset = &firstRecordOffset

		if _, err := store.Install(ctx, nil, "", newManifest); err != nil {
			return err
		}
	}

	return nil
}
