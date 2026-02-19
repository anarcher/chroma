package wal3

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/thanos-io/objstore"
)

// Garbage represents the garbage collection instructions.
type Garbage struct {
	// SnapshotsToDrop is the list of snapshots to remove.
	SnapshotsToDrop []SnapshotPointer `json:"snapshots_to_drop"`

	// SnapshotsToMake is the list of new snapshots to create.
	SnapshotsToMake []Snapshot `json:"snapshots_to_make"`

	// SnapshotForRoot is an optional snapshot to add to the manifest root.
	SnapshotForRoot *SnapshotPointer `json:"snapshot_for_root,omitempty"`

	// FragmentsToDropStart is the starting fragment sequence number to drop.
	FragmentsToDropStart FragmentSeqNo `json:"fragments_to_drop_start"`

	// FragmentsToDropLimit is the ending fragment sequence number to drop (exclusive).
	FragmentsToDropLimit FragmentSeqNo `json:"fragments_to_drop_limit"`

	// ChecksumToDiscard is the setsum of discarded data.
	ChecksumToDiscard Setsum `json:"setsum_to_discard"`

	// FirstToKeep is the first log position to keep.
	FirstToKeep LogPosition `json:"first_to_keep"`
}

// IsEmpty returns true if there is no garbage to collect.
func (g *Garbage) IsEmpty() bool {
	return len(g.SnapshotsToDrop) == 0 &&
		len(g.SnapshotsToMake) == 0 &&
		g.FragmentsToDropStart == g.FragmentsToDropLimit
}

// PrefixedPathsToDelete returns all paths that should be deleted.
func (g *Garbage) PrefixedPathsToDelete(prefix string) []string {
	var paths []string

	// Add fragment paths
	for seqNo := g.FragmentsToDropStart; seqNo < g.FragmentsToDropLimit; seqNo++ {
		paths = append(paths, PrefixedFragmentPath(prefix, seqNo))
	}

	// Add snapshot paths
	for _, snap := range g.SnapshotsToDrop {
		paths = append(paths, fmt.Sprintf("%s/%s", prefix, snap.PathToSnapshot))
	}

	return paths
}

// GarbageCollector manages garbage collection for a log.
type GarbageCollector struct {
	options  GarbageCollectionOptions
	bucket   objstore.Bucket
	prefix   string
	writerID string
}

// GarbageCollectorConfig configures a GarbageCollector.
type GarbageCollectorConfig struct {
	Options  GarbageCollectionOptions
	Bucket   objstore.Bucket
	Prefix   string
	WriterID string
}

// NewGarbageCollector creates a new garbage collector.
func NewGarbageCollector(cfg GarbageCollectorConfig) *GarbageCollector {
	return &GarbageCollector{
		options:  cfg.Options,
		bucket:   cfg.Bucket,
		prefix:   cfg.Prefix,
		writerID: cfg.WriterID,
	}
}

// loadGarbage loads the garbage file from object storage.
func (gc *GarbageCollector) loadGarbage(ctx context.Context) (*Garbage, string, error) {
	path := GarbagePath(gc.prefix)

	r, err := gc.bucket.Get(ctx, path)
	if err != nil {
		if gc.bucket.IsObjNotFoundErr(err) {
			return nil, "", nil
		}
		return nil, "", err
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		return nil, "", err
	}

	// Empty garbage file
	if len(data) == 0 {
		return &Garbage{}, "", nil
	}

	var garbage Garbage
	if err := json.Unmarshal(data, &garbage); err != nil {
		return nil, "", &CorruptGarbageError{Message: err.Error()}
	}

	// Get ETag
	attrs, err := gc.bucket.Attributes(ctx, path)
	if err != nil {
		return nil, "", err
	}

	return &garbage, attrs.ETag, nil
}

// saveGarbage saves the garbage file to object storage.
func (gc *GarbageCollector) saveGarbage(ctx context.Context, garbage *Garbage, currentETag string) error {
	path := GarbagePath(gc.prefix)

	// Check current state
	if currentETag != "" {
		attrs, err := gc.bucket.Attributes(ctx, path)
		if err != nil && !gc.bucket.IsObjNotFoundErr(err) {
			return err
		}
		if err == nil && attrs.ETag != currentETag {
			return ErrLogContentionDurable
		}
	}

	data, err := json.Marshal(garbage)
	if err != nil {
		return &CorruptGarbageError{Message: err.Error()}
	}

	return gc.bucket.Upload(ctx, path, newBytesReader(data))
}

// resetGarbage clears the garbage file.
func (gc *GarbageCollector) resetGarbage(ctx context.Context, currentETag string) error {
	path := GarbagePath(gc.prefix)

	// Verify ETag
	if currentETag != "" {
		attrs, err := gc.bucket.Attributes(ctx, path)
		if err != nil && !gc.bucket.IsObjNotFoundErr(err) {
			return err
		}
		if err == nil && attrs.ETag != currentETag {
			return ErrLogContentionDurable
		}
	}

	// Write empty file
	return gc.bucket.Upload(ctx, path, newBytesReader([]byte{}))
}

// ComputeGarbage computes what should be garbage collected.
func (gc *GarbageCollector) ComputeGarbage(ctx context.Context, manifest *Manifest, cutoff LogPosition) (*Garbage, error) {
	if manifest == nil {
		return nil, ErrUninitializedLog
	}

	garbage := &Garbage{
		SnapshotsToDrop:      []SnapshotPointer{},
		SnapshotsToMake:      []Snapshot{},
		FragmentsToDropStart: FragmentSeqNoBegin,
		FragmentsToDropLimit: FragmentSeqNoBegin,
		ChecksumToDiscard:    NewSetsum(),
		FirstToKeep:          cutoff,
	}

	// Find snapshots to drop
	for _, snap := range manifest.Snapshots {
		if snap.Limit.Offset <= cutoff.Offset {
			garbage.SnapshotsToDrop = append(garbage.SnapshotsToDrop, snap)
			garbage.ChecksumToDiscard = garbage.ChecksumToDiscard.Add(snap.Checksum)
		}
	}

	// Find fragments to drop
	var minSeqNo, maxSeqNo *FragmentSeqNo
	for _, frag := range manifest.Fragments {
		if frag.Limit.Offset <= cutoff.Offset {
			if minSeqNo == nil || frag.SeqNo < *minSeqNo {
				seqNo := frag.SeqNo
				minSeqNo = &seqNo
			}
			if maxSeqNo == nil || frag.SeqNo >= *maxSeqNo {
				seqNo := frag.SeqNo + 1
				maxSeqNo = &seqNo
			}
			garbage.ChecksumToDiscard = garbage.ChecksumToDiscard.Add(frag.Checksum)
		}
	}

	if minSeqNo != nil {
		garbage.FragmentsToDropStart = *minSeqNo
	}
	if maxSeqNo != nil {
		garbage.FragmentsToDropLimit = *maxSeqNo
	}

	if garbage.IsEmpty() {
		return nil, nil
	}

	return garbage, nil
}

// Phase1ComputeGarbage performs phase 1 of garbage collection.
// Pre-condition: manifest/MANIFEST exists.
// Post-condition: gc/GARBAGE exists as a non-empty file, snapshots created.
func (gc *GarbageCollector) Phase1ComputeGarbage(ctx context.Context, keepAtLeast *LogPosition) (bool, error) {
	// Get the garbage collection cutoff from cursors
	cursorStore := NewCursorStore(CursorStoreConfig{
		Options:  DefaultCursorStoreOptions(),
		Bucket:   gc.bucket,
		Prefix:   gc.prefix,
		WriterID: gc.writerID,
	})

	minPos, err := cursorStore.GetMinimumPosition(ctx)
	if err != nil {
		return false, err
	}
	if minPos == nil {
		return false, fmt.Errorf("%w: no cursors found for prefix %s", ErrNoSuchCursor, gc.prefix)
	}

	cutoff := *minPos
	if keepAtLeast != nil && keepAtLeast.Offset < cutoff.Offset {
		cutoff = *keepAtLeast
	}

	// Check if garbage already exists
	garbage, etag, err := gc.loadGarbage(ctx)
	if err != nil {
		return false, err
	}

	if garbage != nil && !garbage.IsEmpty() {
		return true, nil
	}

	// Load manifest
	manifestStore := NewManifestStore(gc.bucket, gc.prefix, gc.options.Throttle)
	manifest, _, err := manifestStore.Load(ctx)
	if err != nil {
		return false, err
	}
	if manifest == nil {
		return false, ErrUninitializedLog
	}

	// Compute garbage
	newGarbage, err := gc.ComputeGarbage(ctx, manifest, cutoff)
	if err != nil {
		return false, err
	}
	if newGarbage == nil {
		return false, nil
	}

	// Save garbage file
	if err := gc.saveGarbage(ctx, newGarbage, etag); err != nil {
		return false, err
	}

	return true, nil
}

// Phase2UpdateManifest performs phase 2 of garbage collection.
// Pre-conditions: manifest/MANIFEST exists, gc/GARBAGE exists.
// Post-condition: contents of gc/GARBAGE are removed from manifest/MANIFEST.
func (gc *GarbageCollector) Phase2UpdateManifest(ctx context.Context) error {
	garbage, _, err := gc.loadGarbage(ctx)
	if err != nil {
		return err
	}
	if garbage == nil || garbage.IsEmpty() {
		return nil
	}

	manifestStore := NewManifestStore(gc.bucket, gc.prefix, gc.options.Throttle)
	manifest, etag, err := manifestStore.Load(ctx)
	if err != nil {
		return err
	}
	if manifest == nil {
		return ErrUninitializedLog
	}

	// Apply garbage to manifest
	newManifest, err := gc.applyGarbage(manifest, garbage)
	if err != nil {
		return err
	}
	if newManifest == nil {
		return nil
	}

	// Install new manifest
	_, err = manifestStore.Install(ctx, manifest, etag, newManifest)
	return err
}

// applyGarbage applies garbage collection to a manifest.
func (gc *GarbageCollector) applyGarbage(manifest *Manifest, garbage *Garbage) (*Manifest, error) {
	if garbage.IsEmpty() {
		return nil, nil
	}

	if garbage.FragmentsToDropStart > garbage.FragmentsToDropLimit {
		return nil, &GarbageCollectionError{
			Message: fmt.Sprintf("garbage has start > limit: %d > %d",
				garbage.FragmentsToDropStart, garbage.FragmentsToDropLimit),
		}
	}

	newManifest := *manifest

	// Remove snapshots
	var newSnapshots []SnapshotPointer
	checksumToDiscard := NewSetsum()
	for _, snap := range newManifest.Snapshots {
		shouldDrop := false
		for _, toDrop := range garbage.SnapshotsToDrop {
			if snap.Checksum.Equal(toDrop.Checksum) {
				shouldDrop = true
				if garbage.SnapshotForRoot == nil || !snap.Checksum.Equal(garbage.SnapshotForRoot.Checksum) {
					checksumToDiscard = checksumToDiscard.Add(snap.Checksum)
				}
				break
			}
		}
		if !shouldDrop {
			newSnapshots = append(newSnapshots, snap)
		}
	}
	newManifest.Snapshots = newSnapshots

	// Remove fragments
	var newFragments []Fragment
	for _, frag := range newManifest.Fragments {
		if frag.SeqNo >= garbage.FragmentsToDropStart && frag.SeqNo < garbage.FragmentsToDropLimit {
			checksumToDiscard = checksumToDiscard.Add(frag.Checksum)
			continue
		}
		newFragments = append(newFragments, frag)
	}
	newManifest.Fragments = newFragments

	// Add snapshot for root if specified
	if garbage.SnapshotForRoot != nil {
		found := false
		for _, snap := range newManifest.Snapshots {
			if snap.Checksum.Equal(garbage.SnapshotForRoot.Checksum) {
				found = true
				break
			}
		}
		if !found {
			newManifest.Snapshots = append([]SnapshotPointer{*garbage.SnapshotForRoot}, newManifest.Snapshots...)
		}
	}

	// Update collected checksum
	newManifest.Collected = newManifest.Collected.Add(garbage.ChecksumToDiscard)
	newManifest.InitialOffset = &garbage.FirstToKeep
	newManifest.InitialSeqNo = &garbage.FragmentsToDropLimit

	// Verify manifest
	if err := newManifest.Scrub(); err != nil {
		return nil, err
	}

	return &newManifest, nil
}

// Phase3DeleteGarbage performs phase 3 of garbage collection.
// Pre-conditions: manifest/MANIFEST exists, gc/GARBAGE exists,
// manifest/MANIFEST does not reference any part of gc/GARBAGE.
// Post-condition: gc/GARBAGE and the files it references get deleted.
func (gc *GarbageCollector) Phase3DeleteGarbage(ctx context.Context) error {
	garbage, etag, err := gc.loadGarbage(ctx)
	if err != nil {
		return err
	}
	if garbage == nil || garbage.IsEmpty() {
		return nil
	}
	if etag == "" {
		return &GarbageCollectionError{Message: "loaded garbage without etag"}
	}

	// Delete all garbage files
	paths := garbage.PrefixedPathsToDelete(gc.prefix)
	for _, path := range paths {
		if err := gc.bucket.Delete(ctx, path); err != nil {
			if !gc.bucket.IsObjNotFoundErr(err) {
				return err
			}
		}
	}

	// Reset garbage file
	return gc.resetGarbage(ctx, etag)
}

// Collect performs all phases of garbage collection.
func (gc *GarbageCollector) Collect(ctx context.Context, keepAtLeast *LogPosition) error {
	hasGarbage, err := gc.Phase1ComputeGarbage(ctx, keepAtLeast)
	if err != nil {
		return err
	}
	if !hasGarbage {
		return nil
	}

	if err := gc.Phase2UpdateManifest(ctx); err != nil {
		return err
	}

	return gc.Phase3DeleteGarbage(ctx)
}

// Destroy completely removes a log from object storage.
func Destroy(ctx context.Context, bucket objstore.Bucket, prefix string) error {
	// List all objects with the prefix
	var paths []string
	err := bucket.Iter(ctx, prefix+"/", func(name string) error {
		paths = append(paths, name)
		return nil
	})
	if err != nil {
		return err
	}

	// Delete all objects
	for _, path := range paths {
		if err := bucket.Delete(ctx, path); err != nil {
			if !bucket.IsObjNotFoundErr(err) {
				return err
			}
		}
	}

	return nil
}
