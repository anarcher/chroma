package wal3

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/thanos-io/objstore"
)

// Manifest describes the metadata of a log.
// It transitively names every file in object storage that is part of the log.
type Manifest struct {
	// Checksum is the cryptographic checksum of the entire log.
	Checksum Setsum `json:"setsum"`

	// Collected is the checksum of garbage-collected data.
	Collected Setsum `json:"collected"`

	// AccBytes is the total accumulated bytes.
	AccBytes uint64 `json:"acc_bytes"`

	// Writer is the identity of the last writer.
	Writer string `json:"writer"`

	// Snapshots contains snapshot pointers.
	Snapshots []SnapshotPointer `json:"snapshots"`

	// Fragments contains fragment metadata.
	Fragments []Fragment `json:"fragments"`

	// InitialOffset is the initial log offset (for bootstrapped logs).
	InitialOffset *LogPosition `json:"initial_offset,omitempty"`

	// InitialSeqNo is the initial fragment sequence number (for bootstrapped logs).
	InitialSeqNo *FragmentSeqNo `json:"initial_seq_no,omitempty"`
}

// NewEmptyManifest creates a new empty manifest.
func NewEmptyManifest(writer string) *Manifest {
	return &Manifest{
		Checksum:  NewSetsum(),
		Collected: NewSetsum(),
		AccBytes:  0,
		Writer:    writer,
		Snapshots: []SnapshotPointer{},
		Fragments: []Fragment{},
	}
}

// OldestTimestamp returns the oldest log position in the manifest.
func (m *Manifest) OldestTimestamp() LogPosition {
	var minFrag, minSnap *LogPosition

	for _, f := range m.Fragments {
		if minFrag == nil || f.Start.Offset < minFrag.Offset {
			pos := f.Start
			minFrag = &pos
		}
	}
	for _, s := range m.Snapshots {
		if minSnap == nil || s.Start.Offset < minSnap.Offset {
			pos := s.Start
			minSnap = &pos
		}
	}

	switch {
	case minFrag != nil && minSnap != nil:
		if minFrag.Offset < minSnap.Offset {
			return *minFrag
		}
		return *minSnap
	case minFrag != nil:
		return *minFrag
	case minSnap != nil:
		return *minSnap
	default:
		if m.InitialOffset != nil {
			return *m.InitialOffset
		}
		return NewLogPosition(1)
	}
}

// NextWriteTimestamp returns the log position of the next record to be written.
func (m *Manifest) NextWriteTimestamp() LogPosition {
	var maxFrag, maxSnap *LogPosition

	for _, f := range m.Fragments {
		if maxFrag == nil || f.Limit.Offset > maxFrag.Offset {
			pos := f.Limit
			maxFrag = &pos
		}
	}
	for _, s := range m.Snapshots {
		if maxSnap == nil || s.Limit.Offset > maxSnap.Offset {
			pos := s.Limit
			maxSnap = &pos
		}
	}

	switch {
	case maxFrag != nil && maxSnap != nil:
		if maxFrag.Offset > maxSnap.Offset {
			return *maxFrag
		}
		return *maxSnap
	case maxFrag != nil:
		return *maxFrag
	case maxSnap != nil:
		return *maxSnap
	default:
		if m.InitialOffset != nil {
			return *m.InitialOffset
		}
		return NewLogPosition(1)
	}
}

// NextFragmentSeqNo returns the next fragment sequence number to generate.
func (m *Manifest) NextFragmentSeqNo() (FragmentSeqNo, bool) {
	var maxSeqNo *FragmentSeqNo
	for _, f := range m.Fragments {
		if maxSeqNo == nil || f.SeqNo > *maxSeqNo {
			seqNo := f.SeqNo
			maxSeqNo = &seqNo
		}
	}

	if maxSeqNo != nil {
		next, ok := maxSeqNo.Successor()
		return next, ok
	}

	if m.InitialSeqNo != nil {
		return *m.InitialSeqNo, true
	}

	return FragmentSeqNoBegin, true
}

// CanApplyFragment returns true if the fragment can be applied to this manifest.
func (m *Manifest) CanApplyFragment(fragment *Fragment) bool {
	nextSeqNo, ok := m.NextFragmentSeqNo()
	if !ok {
		return false
	}
	return fragment.SeqNo == nextSeqNo && fragment.Start.Offset < fragment.Limit.Offset
}

// ApplyFragment applies a fragment to the manifest.
func (m *Manifest) ApplyFragment(fragment Fragment) {
	m.Checksum = m.Checksum.Add(fragment.Checksum)
	m.AccBytes += fragment.NumBytes
	m.Fragments = append(m.Fragments, fragment)
}

// ContainsPosition returns true if some fragment overlaps with the given position.
func (m *Manifest) ContainsPosition(pos LogPosition) bool {
	for _, f := range m.Fragments {
		if f.PossiblyContainsPosition(pos) {
			return true
		}
	}
	return false
}

// FragmentForPosition returns the fragment containing the given position.
func (m *Manifest) FragmentForPosition(pos LogPosition) *Fragment {
	for i := range m.Fragments {
		if m.Fragments[i].Limit.Offset >= pos.Offset {
			return &m.Fragments[i]
		}
	}
	return nil
}

// RoundToBoundary rounds a position down to the nearest boundary.
func (m *Manifest) RoundToBoundary(pos LogPosition) *LogPosition {
	for _, snap := range m.Snapshots {
		if ContainsOffset(snap.Start, snap.Limit, pos.Offset) {
			return &snap.Start
		}
	}
	for _, frag := range m.Fragments {
		if ContainsOffset(frag.Start, frag.Limit, pos.Offset) {
			return &frag.Start
		}
	}
	if pos == m.NextWriteTimestamp() {
		return &pos
	}
	return nil
}

// EstimateSize estimates the size of the manifest in bytes.
func (m *Manifest) EstimateSize() int {
	size := 0
	for _, f := range m.Fragments {
		size += FragmentJSONSizeEstimate + len(f.Path)
	}
	for _, s := range m.Snapshots {
		size += SnapshotPointerJSONSizeEstimate + len(s.PathToSnapshot)
	}
	return size + 256 // base manifest overhead
}

// GenerateSnapshot possibly generates a new snapshot if conditions are right.
func (m *Manifest) GenerateSnapshot(options SnapshotOptions, writer string) *Snapshot {
	// Check if we need to snapshot snapshots at higher depths
	var maxDepth uint8
	for _, s := range m.Snapshots {
		if s.Depth > maxDepth {
			maxDepth = s.Depth
		}
	}

	snapshotDepth := maxDepth
	for snapshotDepth > 0 {
		var snapshots []SnapshotPointer
		var checksum Setsum

		// Collect snapshots at this depth (in reverse order)
		for i := len(m.Snapshots) - 1; i >= 0; i-- {
			snap := m.Snapshots[i]
			if snap.Depth < snapshotDepth {
				continue
			} else if snap.Depth == snapshotDepth && len(snapshots) < options.SnapshotRolloverThreshold {
				snapshots = append([]SnapshotPointer{snap}, snapshots...)
				checksum = checksum.Add(snap.Checksum)
			} else {
				break
			}
		}

		if len(snapshots) >= options.SnapshotRolloverThreshold {
			path := UnprefixedSnapshotPath(checksum)
			return &Snapshot{
				Path:      path,
				Depth:     snapshotDepth + 1,
				Checksum:  checksum,
				Writer:    writer,
				Snapshots: snapshots,
				Fragments: nil,
			}
		}
		snapshotDepth--
	}

	// Check if we need to snapshot fragments
	if len(m.Fragments) >= options.FragmentRolloverThreshold {
		var checksum Setsum
		var fragments []Fragment

		// Find max seq no
		var maxFragSeqNo FragmentSeqNo
		for _, f := range m.Fragments {
			if f.SeqNo > maxFragSeqNo {
				maxFragSeqNo = f.SeqNo
			}
		}

		for _, f := range m.Fragments {
			// Keep the last fragment for seq no calculation
			if len(fragments) < options.FragmentRolloverThreshold && f.SeqNo != maxFragSeqNo {
				checksum = checksum.Add(f.Checksum)
				fragments = append(fragments, f)
			}
		}

		if len(fragments) >= options.FragmentRolloverThreshold {
			path := UnprefixedSnapshotPath(checksum)
			return &Snapshot{
				Path:      path,
				Depth:     1,
				Checksum:  checksum,
				Writer:    writer,
				Snapshots: nil,
				Fragments: fragments,
			}
		}
	}

	return nil
}

// ApplySnapshot applies a snapshot to the manifest.
func (m *Manifest) ApplySnapshot(snapshot *Snapshot) error {
	// Verify fragments match
	if len(snapshot.Fragments) > len(m.Fragments) {
		return &CorruptManifestError{
			Message: fmt.Sprintf("snapshot has more fragments than manifest: %d > %d",
				len(snapshot.Fragments), len(m.Fragments)),
		}
	}

	for i, sf := range snapshot.Fragments {
		if m.Fragments[i] != sf {
			return &CorruptManifestError{
				Message: fmt.Sprintf("fragment %d does not match", i),
			}
		}
	}

	// Remove snapshots now part of the current snapshot
	var newSnapshots []SnapshotPointer
	for _, s := range m.Snapshots {
		found := false
		for _, snapshotSnap := range snapshot.Snapshots {
			if s.Checksum.Equal(snapshotSnap.Checksum) {
				found = true
				break
			}
		}
		if !found {
			newSnapshots = append(newSnapshots, s)
		}
	}
	m.Snapshots = newSnapshots

	// Remove fragments referenced by the snapshot
	m.Fragments = m.Fragments[len(snapshot.Fragments):]

	// Add the new snapshot pointer
	m.Snapshots = append(m.Snapshots, snapshot.ToPointer())

	return nil
}

// Scrub validates the manifest without I/O.
func (m *Manifest) Scrub() error {
	var calculatedChecksum Setsum

	for _, snap := range m.Snapshots {
		calculatedChecksum = calculatedChecksum.Add(snap.Checksum)
	}
	for _, frag := range m.Fragments {
		calculatedChecksum = calculatedChecksum.Add(frag.Checksum)
	}

	expected := calculatedChecksum.Add(m.Collected)
	if !m.Checksum.Equal(expected) {
		return &CorruptManifestError{
			Message: fmt.Sprintf("setsum mismatch: expected %s != observed %s+%s",
				m.Checksum.Hexdigest(), calculatedChecksum.Hexdigest(), m.Collected.Hexdigest()),
		}
	}

	// Verify snapshots are sequential
	for i := 1; i < len(m.Snapshots); i++ {
		if m.Snapshots[i-1].Limit != m.Snapshots[i].Start {
			return &CorruptManifestError{
				Message: fmt.Sprintf("snapshots not sequential: gap %v -> %v",
					m.Snapshots[i-1].Limit, m.Snapshots[i].Start),
			}
		}
	}

	// Verify fragments are sequential
	for i := 1; i < len(m.Fragments); i++ {
		if m.Fragments[i-1].Limit != m.Fragments[i].Start {
			return &CorruptManifestError{
				Message: fmt.Sprintf("fragments not sequential: gap %v -> %v",
					m.Fragments[i-1].Limit, m.Fragments[i].Start),
			}
		}
	}

	// Verify snapshots-fragments continuity
	if len(m.Snapshots) > 0 && len(m.Fragments) > 0 {
		lastSnap := m.Snapshots[len(m.Snapshots)-1]
		firstFrag := m.Fragments[0]
		if lastSnap.Limit != firstFrag.Start {
			return &CorruptManifestError{
				Message: fmt.Sprintf("snapshot-fragment gap: %v -> %v",
					lastSnap.Limit, firstFrag.Start),
			}
		}
	}

	return nil
}

// ManifestStore handles manifest persistence to object storage.
type ManifestStore struct {
	bucket  objstore.Bucket
	prefix  string
	options ThrottleOptions
}

// NewManifestStore creates a new manifest store.
func NewManifestStore(bucket objstore.Bucket, prefix string, options ThrottleOptions) *ManifestStore {
	return &ManifestStore{
		bucket:  bucket,
		prefix:  prefix,
		options: options,
	}
}

// Load loads the manifest from object storage.
func (ms *ManifestStore) Load(ctx context.Context) (*Manifest, string, error) {
	path := ManifestPath(ms.prefix)

	reader, err := ms.bucket.Get(ctx, path)
	if err != nil {
		if ms.bucket.IsObjNotFoundErr(err) {
			return nil, "", nil
		}
		return nil, "", err
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, "", err
	}

	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, "", &CorruptManifestError{Message: err.Error()}
	}

	// Get ETag via Attributes
	attrs, err := ms.bucket.Attributes(ctx, path)
	if err != nil {
		return nil, "", err
	}

	return &manifest, attrs.ETag, nil
}

// Initialize creates a new empty manifest.
func (ms *ManifestStore) Initialize(ctx context.Context, writer string) error {
	manifest := NewEmptyManifest(writer)
	return ms.initializeFromManifest(ctx, manifest)
}

func (ms *ManifestStore) initializeFromManifest(ctx context.Context, manifest *Manifest) error {
	data, err := json.Marshal(manifest)
	if err != nil {
		return &CorruptManifestError{Message: err.Error()}
	}

	path := ManifestPath(ms.prefix)

	// Check if manifest already exists
	exists, err := ms.bucket.Exists(ctx, path)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyInitialized
	}

	return ms.bucket.Upload(ctx, path, newBytesReader(data))
}

// Install installs a new manifest, using conditional write if currentETag is provided.
func (ms *ManifestStore) Install(ctx context.Context, current *Manifest, currentETag string, new *Manifest) (string, error) {
	data, err := json.Marshal(new)
	if err != nil {
		return "", &CorruptManifestError{Message: err.Error()}
	}

	path := ManifestPath(ms.prefix)

	// If we have a current ETag, we need to do a conditional update
	// Note: objstore doesn't directly support conditional writes,
	// so we do a read-check-write pattern with retries
	if currentETag != "" {
		// Verify the current state hasn't changed
		attrs, err := ms.bucket.Attributes(ctx, path)
		if err != nil {
			return "", err
		}
		if attrs.ETag != currentETag {
			return "", ErrLogContentionDurable
		}
	}

	if err := ms.bucket.Upload(ctx, path, newBytesReader(data)); err != nil {
		return "", err
	}

	// Get new ETag
	attrs, err := ms.bucket.Attributes(ctx, path)
	if err != nil {
		return "", err
	}

	return attrs.ETag, nil
}

// SnapshotStore handles snapshot persistence to object storage.
type SnapshotStore struct {
	bucket  objstore.Bucket
	prefix  string
	options ThrottleOptions
}

// NewSnapshotStore creates a new snapshot store.
func NewSnapshotStore(bucket objstore.Bucket, prefix string, options ThrottleOptions) *SnapshotStore {
	return &SnapshotStore{
		bucket:  bucket,
		prefix:  prefix,
		options: options,
	}
}

// Load loads a snapshot from object storage.
func (ss *SnapshotStore) Load(ctx context.Context, pointer *SnapshotPointer) (*Snapshot, error) {
	path := fmt.Sprintf("%s/%s", ss.prefix, pointer.PathToSnapshot)

	reader, err := ss.bucket.Get(ctx, path)
	if err != nil {
		if ss.bucket.IsObjNotFoundErr(err) {
			return nil, nil
		}
		return nil, err
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}

	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, &CorruptManifestError{Message: err.Error()}
	}

	return &snapshot, nil
}

// Install stores a snapshot and returns its pointer.
func (ss *SnapshotStore) Install(ctx context.Context, snapshot *Snapshot) (*SnapshotPointer, error) {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return nil, &CorruptManifestError{Message: err.Error()}
	}

	path := fmt.Sprintf("%s/%s", ss.prefix, snapshot.Path)

	// Snapshots are content-addressable, so if it exists, we're done
	exists, err := ss.bucket.Exists(ctx, path)
	if err != nil {
		return nil, err
	}
	if exists {
		ptr := snapshot.ToPointer()
		return &ptr, nil
	}

	if err := ss.bucket.Upload(ctx, path, newBytesReader(data)); err != nil {
		return nil, err
	}

	ptr := snapshot.ToPointer()
	return &ptr, nil
}

// Cursor represents a pinned log position.
type Cursor struct {
	// Position is the pinned log position.
	Position LogPosition `json:"position"`

	// EpochUs is the UNIX epoch in microseconds when the cursor was created.
	EpochUs uint64 `json:"epoch_us"`

	// Writer is the identity of the cursor creator.
	Writer string `json:"writer"`
}

// NewCursor creates a new cursor.
func NewCursor(position LogPosition, writer string) *Cursor {
	return &Cursor{
		Position: position,
		EpochUs:  uint64(time.Now().UnixMicro()),
		Writer:   writer,
	}
}

// Witness represents a cursor with its ETag for conditional updates.
type Witness struct {
	Cursor Cursor `json:"cursor"`
	ETag   string `json:"-"`
}

// bytesReader implements io.Reader for a byte slice
type bytesReader struct {
	data []byte
	pos  int
}

func newBytesReader(data []byte) *bytesReader {
	return &bytesReader{data: data}
}

func (r *bytesReader) Read(p []byte) (n int, err error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n = copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}
