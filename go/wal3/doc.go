// Package wal3 provides a Write-Ahead Log implementation backed by object storage.
//
// WAL3 is designed for high-throughput, durable logging with support for:
//   - Object storage backends (S3, GCS, Azure, etc.) via thanos-io/objstore
//   - Cryptographic integrity via setsum (order-agnostic checksums)
//   - Hierarchical snapshots for efficient metadata management
//   - Garbage collection with three-phase protocol
//   - Cursor-based position tracking
//
// # Architecture
//
// WAL3 stores data in a hierarchical structure:
//
//	{prefix}/manifest/MANIFEST     - Root metadata (mutable)
//	{prefix}/snapshot/SNAPSHOT.*   - Immutable snapshot metadata
//	{prefix}/log/Bucket=*/FragmentSeqNo=*.parquet - Immutable data fragments
//	{prefix}/cursor/*.json         - Cursor position files
//	{prefix}/gc/GARBAGE            - Garbage collection coordination
//
// # Usage
//
// Basic write operations:
//
//	cfg := wal3.LogWriterConfig{
//	    Options:  wal3.DefaultLogWriterOptions(),
//	    Bucket:   bucket,
//	    Prefix:   "my-log",
//	    WriterID: "writer-1",
//	}
//	writer, _ := wal3.NewLogWriter(cfg)
//	writer.OpenOrInitialize(ctx)
//	pos, _ := writer.Append(ctx, []byte("hello world"))
//
// Reading:
//
//	reader := writer.Reader(wal3.DefaultLogReaderOptions())
//	reader.Open(ctx)
//	records, _ := reader.ReadFromPosition(ctx, pos, wal3.DefaultLimits())
//
// Cursor management:
//
//	cursors := writer.Cursors(wal3.DefaultCursorStoreOptions())
//	cursors.CreateOrUpdateCursor(ctx, wal3.CompactionCursor, pos)
//
// Garbage collection:
//
//	gc := wal3.NewGarbageCollector(wal3.GarbageCollectorConfig{
//	    Options: wal3.DefaultGarbageCollectionOptions(),
//	    Bucket:  bucket,
//	    Prefix:  "my-log",
//	})
//	gc.Collect(ctx, nil)
//
// # Error Handling
//
// WAL3 uses specific error types for different failure conditions:
//   - ErrUninitializedLog: Log has not been initialized
//   - ErrLogContentionDurable: Contention occurred but data is durable
//   - ErrLogContentionRetry: Contention occurred, operation can be retried
//   - ErrLogContentionFailure: Contention with unknown durability state
//   - ErrGarbageCollected: Requested data has been garbage collected
//
// # Concurrency
//
// WAL3 is designed for single-writer, multiple-reader access patterns.
// Multiple writers will experience contention, which is handled via
// optimistic concurrency control with ETag-based conditional writes.
package wal3
