package wal3

import "time"

// ThrottleOptions control admission to object storage and batch size/interval.
type ThrottleOptions struct {
	// BatchSizeBytes is the maximum number of bytes to batch. Defaults to 64MB.
	BatchSizeBytes int `json:"batch_size_bytes"`

	// BatchInterval is the maximum duration to batch. Defaults to 100ms.
	BatchInterval time.Duration `json:"batch_interval_us"`

	// Throughput is the maximum number of operations per second. Defaults to 2000.
	Throughput int `json:"throughput"`

	// Headroom is the number of operations per second reserved for backoff/retry. Defaults to 1500.
	Headroom int `json:"headroom"`
}

// DefaultThrottleOptions returns the default throttle options.
func DefaultThrottleOptions() ThrottleOptions {
	return ThrottleOptions{
		BatchSizeBytes: 64_000_000,            // 64MB
		BatchInterval:  100 * time.Millisecond, // 100ms
		Throughput:     2000,
		Headroom:       1500,
	}
}

// SnapshotOptions control the size of snapshots and manifests.
type SnapshotOptions struct {
	// SnapshotRolloverThreshold is the maximum number of snapshot pointers
	// to embed in a snapshot or manifest.
	SnapshotRolloverThreshold int `json:"snapshot_rollover_threshold"`

	// FragmentRolloverThreshold is the maximum number of fragment pointers
	// to embed in a snapshot or manifest.
	FragmentRolloverThreshold int `json:"fragment_rollover_threshold"`
}

// DefaultSnapshotOptions returns the default snapshot options.
func DefaultSnapshotOptions() SnapshotOptions {
	return SnapshotOptions{
		// Corresponds to ~365 pointers per snapshot (256KB / 142 bytes per pointer estimate)
		SnapshotRolloverThreshold: (1 << 18) / SnapshotPointerJSONSizeEstimate,
		// Corresponds to ~512 fragments per snapshot (512KB / 256 bytes per fragment estimate)
		FragmentRolloverThreshold: (1 << 19) / FragmentJSONSizeEstimate,
	}
}

// LogWriterOptions control the behavior of the log writer.
type LogWriterOptions struct {
	// ThrottleFragment controls throttling for fragment operations.
	ThrottleFragment ThrottleOptions `json:"throttle_fragment"`

	// ThrottleManifest controls throttling for manifest operations.
	ThrottleManifest ThrottleOptions `json:"throttle_manifest"`

	// SnapshotManifest controls snapshot generation.
	SnapshotManifest SnapshotOptions `json:"snapshot_manifest"`
}

// DefaultLogWriterOptions returns the default log writer options.
func DefaultLogWriterOptions() LogWriterOptions {
	return LogWriterOptions{
		ThrottleFragment: DefaultThrottleOptions(),
		ThrottleManifest: DefaultThrottleOptions(),
		SnapshotManifest: DefaultSnapshotOptions(),
	}
}

// LogReaderOptions control the behavior of the log reader.
type LogReaderOptions struct {
	// Throttle controls throttling for read operations.
	Throttle ThrottleOptions `json:"throttle"`
}

// DefaultLogReaderOptions returns the default log reader options.
func DefaultLogReaderOptions() LogReaderOptions {
	return LogReaderOptions{
		Throttle: DefaultThrottleOptions(),
	}
}

// CursorStoreOptions control the behavior of the cursor store.
type CursorStoreOptions struct {
	// Concurrency is the number of concurrent cursor operations per cursor store.
	Concurrency int `json:"concurrency"`
}

// DefaultCursorStoreOptions returns the default cursor store options.
func DefaultCursorStoreOptions() CursorStoreOptions {
	return CursorStoreOptions{
		Concurrency: 10,
	}
}

// GarbageCollectionOptions control the behavior of garbage collection.
type GarbageCollectionOptions struct {
	// Throttle controls throttling for delete operations.
	Throttle ThrottleOptions `json:"throttle"`
}

// DefaultGarbageCollectionOptions returns the default garbage collection options.
func DefaultGarbageCollectionOptions() GarbageCollectionOptions {
	return GarbageCollectionOptions{
		Throttle: DefaultThrottleOptions(),
	}
}
