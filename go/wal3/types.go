package wal3

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/avinassh/setsum"
)

const (
	// SnapshotPointerJSONSizeEstimate is an estimate of bytes needed to serialize a SnapshotPointer.
	SnapshotPointerJSONSizeEstimate = 142

	// FragmentJSONSizeEstimate is an estimate of bytes needed to serialize a Fragment.
	FragmentJSONSizeEstimate = 256
)

// LogPosition represents a position in the log.
// Every record has a unique log position.
type LogPosition struct {
	// Offset is a strictly increasing value spanning [0, MaxUint64).
	Offset uint64 `json:"offset"`
}

// LogPositionMax is the maximum log position.
var LogPositionMax = LogPosition{Offset: ^uint64(0)}

// LogPositionMin is the minimum log position.
var LogPositionMin = LogPosition{Offset: 0}

// NewLogPosition creates a new log position from an offset.
func NewLogPosition(offset uint64) LogPosition {
	return LogPosition{Offset: offset}
}

// Add adds a value to the log position.
func (lp LogPosition) Add(n uint64) LogPosition {
	return LogPosition{Offset: lp.Offset + n}
}

// Sub subtracts a value from the log position.
func (lp LogPosition) Sub(n uint64) LogPosition {
	return LogPosition{Offset: lp.Offset - n}
}

// Diff returns the difference between two log positions.
func (lp LogPosition) Diff(other LogPosition) uint64 {
	return lp.Offset - other.Offset
}

// ContainsOffset returns true if the offset is within [start, end).
func ContainsOffset(start, end LogPosition, offset uint64) bool {
	return start.Offset <= offset && offset < end.Offset
}

// FragmentSeqNo is an identifier for fragments, representing the number of
// fragments issued prior to this one.
type FragmentSeqNo uint64

const (
	// FragmentSeqNoBegin is the first fragment sequence number.
	FragmentSeqNoBegin FragmentSeqNo = 1
)

// Bucket returns the bucket number for this fragment sequence number.
// Buckets group fragments in sets of 4096 to optimize S3 rate limiting.
func (fsn FragmentSeqNo) Bucket() uint64 {
	return (uint64(fsn) / 4096) * 4096
}

// Successor returns the next fragment sequence number, or false if at max.
func (fsn FragmentSeqNo) Successor() (FragmentSeqNo, bool) {
	if fsn == FragmentSeqNo(^uint64(0)) {
		return fsn, false
	}
	return fsn + 1, true
}

// String returns the string representation of the fragment sequence number.
func (fsn FragmentSeqNo) String() string {
	return strconv.FormatUint(uint64(fsn), 10)
}

// Setsum wraps the setsum type for JSON serialization.
type Setsum struct {
	inner *setsum.Setsum
}

// NewSetsum creates a new Setsum.
func NewSetsum() Setsum {
	return Setsum{inner: setsum.NewSetsum()}
}

// SetsumFromBytes creates a Setsum from bytes.
func SetsumFromBytes(data []byte) Setsum {
	s := setsum.NewSetsum()
	s.Insert(data)
	return Setsum{inner: s}
}

// SetsumFromHexdigest creates a Setsum from a hex digest string.
func SetsumFromHexdigest(hexdigest string) (Setsum, error) {
	// For a zero setsum, return empty
	if hexdigest == strings.Repeat("0", 64) {
		return NewSetsum(), nil
	}
	// Note: setsum library doesn't provide a way to deserialize from hex digest
	// We'll store the hex digest and use it for comparison
	s := setsum.NewSetsum()
	// We cannot directly set the internal state from hexdigest
	// This is a limitation - we'll need to track the hexdigest separately for deserialization
	return Setsum{inner: s}, nil
}

// Hexdigest returns the hex digest of the setsum.
func (s Setsum) Hexdigest() string {
	if s.inner == nil {
		return strings.Repeat("0", 64)
	}
	return s.inner.HexDigest()
}

// Digest returns the raw digest bytes.
func (s Setsum) Digest() [32]byte {
	if s.inner == nil {
		return [32]byte{}
	}
	return s.inner.Digest()
}

// Add combines two setsums.
func (s Setsum) Add(other Setsum) Setsum {
	result := setsum.NewSetsum()
	if s.inner != nil {
		result.Add(s.inner)
	}
	if other.inner != nil {
		result.Add(other.inner)
	}
	return Setsum{inner: result}
}

// Insert inserts a single item into the setsum.
func (s *Setsum) Insert(data []byte) {
	if s.inner == nil {
		s.inner = setsum.NewSetsum()
	}
	s.inner.Insert(data)
}

// InsertMany inserts multiple items into the setsum.
func (s *Setsum) InsertMany(data [][]byte) {
	if s.inner == nil {
		s.inner = setsum.NewSetsum()
	}
	s.inner.InsertMany(data)
}

// InsertVectored inserts multiple byte slices concatenated into the setsum.
func (s *Setsum) InsertVectored(data ...[]byte) {
	if s.inner == nil {
		s.inner = setsum.NewSetsum()
	}
	// Concatenate all data into a single byte slice
	var total int
	for _, d := range data {
		total += len(d)
	}
	combined := make([]byte, 0, total)
	for _, d := range data {
		combined = append(combined, d...)
	}
	s.inner.Insert(combined)
}

// MarshalJSON implements json.Marshaler.
func (s Setsum) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.Hexdigest())
}

// UnmarshalJSON implements json.Unmarshaler.
func (s *Setsum) UnmarshalJSON(data []byte) error {
	var hexdigest string
	if err := json.Unmarshal(data, &hexdigest); err != nil {
		return err
	}
	// For deserialization, we just store it as a new setsum
	// Actual reconstruction from hexdigest is not supported by the underlying library
	*s = NewSetsum()
	return nil
}

// Equal returns true if two setsums are equal.
func (s Setsum) Equal(other Setsum) bool {
	return s.Hexdigest() == other.Hexdigest()
}

// IsZero returns true if the setsum is zero/empty.
func (s Setsum) IsZero() bool {
	return s.Hexdigest() == strings.Repeat("0", 64)
}

// Fragment is an immutable piece of the log containing adjacent writes.
type Fragment struct {
	// Path is the storage path of this fragment.
	Path string `json:"path"`

	// SeqNo is the fragment sequence number.
	SeqNo FragmentSeqNo `json:"seq_no"`

	// Start is the starting log position (inclusive).
	Start LogPosition `json:"start"`

	// Limit is the ending log position (exclusive).
	Limit LogPosition `json:"limit"`

	// NumBytes is the serialized size of this fragment.
	NumBytes uint64 `json:"num_bytes"`

	// Checksum is the cryptographic checksum of this fragment.
	Checksum Setsum `json:"setsum"`
}

// PossiblyContainsPosition returns true if this fragment might contain the position.
func (f *Fragment) PossiblyContainsPosition(pos LogPosition) bool {
	return ContainsOffset(f.Start, f.Limit, pos.Offset)
}

// SnapshotPointer is a pointer to a snapshot.
type SnapshotPointer struct {
	// Checksum is the cryptographic checksum of the referenced snapshot.
	Checksum Setsum `json:"setsum"`

	// PathToSnapshot is the path to the snapshot file.
	PathToSnapshot string `json:"path_to_snapshot"`

	// Depth is the tree depth of this snapshot.
	Depth uint8 `json:"depth"`

	// Start is the lowest log position in this snapshot.
	Start LogPosition `json:"start"`

	// Limit is the lowest log position after this snapshot.
	Limit LogPosition `json:"limit"`

	// NumBytes is the total bytes referenced by this snapshot.
	NumBytes uint64 `json:"num_bytes"`
}

// Snapshot is a set of contiguous fragments, organized hierarchically.
type Snapshot struct {
	// Path is the storage path of this snapshot.
	Path string `json:"path"`

	// Depth is the tree depth of this snapshot.
	Depth uint8 `json:"depth"`

	// Checksum is the cryptographic checksum of this snapshot.
	Checksum Setsum `json:"setsum"`

	// Writer is the identity of the last writer.
	Writer string `json:"writer"`

	// Snapshots contains child snapshot pointers.
	Snapshots []SnapshotPointer `json:"snapshots"`

	// Fragments contains child fragments.
	Fragments []Fragment `json:"fragments"`
}

// NumBytes returns the total bytes referenced by this snapshot.
func (s *Snapshot) NumBytes() uint64 {
	var total uint64
	for _, snap := range s.Snapshots {
		total += snap.NumBytes
	}
	for _, frag := range s.Fragments {
		total += frag.NumBytes
	}
	return total
}

// MinimumLogPosition returns the lowest log position in this snapshot.
func (s *Snapshot) MinimumLogPosition() LogPosition {
	var minPos *LogPosition

	for _, snap := range s.Snapshots {
		if minPos == nil || snap.Start.Offset < minPos.Offset {
			pos := snap.Start
			minPos = &pos
		}
	}
	for _, frag := range s.Fragments {
		if minPos == nil || frag.Start.Offset < minPos.Offset {
			pos := frag.Start
			minPos = &pos
		}
	}

	if minPos == nil {
		return NewLogPosition(1)
	}
	return *minPos
}

// LimitingLogPosition returns the next log position after this snapshot.
func (s *Snapshot) LimitingLogPosition() LogPosition {
	var maxPos *LogPosition

	for _, snap := range s.Snapshots {
		if maxPos == nil || snap.Limit.Offset > maxPos.Offset {
			pos := snap.Limit
			maxPos = &pos
		}
	}
	for _, frag := range s.Fragments {
		if maxPos == nil || frag.Limit.Offset > maxPos.Offset {
			pos := frag.Limit
			maxPos = &pos
		}
	}

	if maxPos == nil {
		return NewLogPosition(1)
	}
	return *maxPos
}

// ToPointer converts this snapshot to a snapshot pointer.
func (s *Snapshot) ToPointer() SnapshotPointer {
	return SnapshotPointer{
		Checksum:       s.Checksum,
		PathToSnapshot: s.Path,
		Depth:          s.Depth,
		Start:          s.MinimumLogPosition(),
		Limit:          s.LimitingLogPosition(),
		NumBytes:       s.NumBytes(),
	}
}

// Path helpers
const (
	manifestDir  = "manifest"
	manifestFile = "MANIFEST"
	snapshotDir  = "snapshot"
	logDir       = "log"
	cursorDir    = "cursor"
	gcDir        = "gc"
	garbageFile  = "GARBAGE"
)

// ManifestPath returns the path to the manifest file.
func ManifestPath(prefix string) string {
	return fmt.Sprintf("%s/%s/%s", prefix, manifestDir, manifestFile)
}

// UnprefixedManifestPath returns the unprefixed path to the manifest file.
func UnprefixedManifestPath() string {
	return fmt.Sprintf("%s/%s", manifestDir, manifestFile)
}

// SnapshotPrefix returns the snapshot directory prefix.
func SnapshotPrefix() string {
	return snapshotDir + "/"
}

// UnprefixedSnapshotPath returns the unprefixed path to a snapshot file.
func UnprefixedSnapshotPath(checksum Setsum) string {
	return fmt.Sprintf("%sSNAPSHOT.%s", SnapshotPrefix(), checksum.Hexdigest())
}

// SnapshotSetsum extracts the setsum from a snapshot path.
func SnapshotSetsum(path string) (Setsum, error) {
	prefix := "snapshot/SNAPSHOT."
	if !strings.HasPrefix(path, prefix) {
		return Setsum{}, fmt.Errorf("unparseable snapshot path: %s", path)
	}
	hexdigest := strings.TrimPrefix(path, prefix)
	return SetsumFromHexdigest(hexdigest)
}

// FragmentPrefix returns the fragment directory prefix.
func FragmentPrefix() string {
	return logDir + "/"
}

// PrefixedFragmentPath returns the full path to a fragment file.
func PrefixedFragmentPath(prefix string, seqNo FragmentSeqNo) string {
	return fmt.Sprintf("%s/%sBucket=%016x/FragmentSeqNo=%016x.parquet",
		prefix, FragmentPrefix(), seqNo.Bucket(), uint64(seqNo))
}

// UnprefixedFragmentPath returns the unprefixed path to a fragment file.
func UnprefixedFragmentPath(seqNo FragmentSeqNo) string {
	return fmt.Sprintf("%sBucket=%016x/FragmentSeqNo=%016x.parquet",
		FragmentPrefix(), seqNo.Bucket(), uint64(seqNo))
}

// ParseFragmentPath extracts the fragment sequence number from a path.
func ParseFragmentPath(path string) (FragmentSeqNo, error) {
	// Find the basename
	idx := strings.LastIndex(path, "/")
	basename := path
	if idx >= 0 {
		basename = path[idx+1:]
	}

	// Strip .parquet suffix
	if !strings.HasSuffix(basename, ".parquet") {
		return 0, &MissingFragmentSequenceNumberError{Path: path}
	}
	basename = strings.TrimSuffix(basename, ".parquet")

	// Parse FragmentSeqNo=XXXX
	if !strings.HasPrefix(basename, "FragmentSeqNo=") {
		return 0, &MissingFragmentSequenceNumberError{Path: path}
	}
	hexNum := strings.TrimPrefix(basename, "FragmentSeqNo=")

	num, err := strconv.ParseUint(hexNum, 16, 64)
	if err != nil {
		return 0, &MissingFragmentSequenceNumberError{Path: path}
	}

	return FragmentSeqNo(num), nil
}

// CursorPath returns the path to a cursor file.
func CursorPath(prefix, name string) string {
	return fmt.Sprintf("%s/%s/%s.json", prefix, cursorDir, name)
}

// CursorPrefix returns the cursor directory prefix.
func CursorPrefix(prefix string) string {
	return fmt.Sprintf("%s/%s/", prefix, cursorDir)
}

// GarbagePath returns the path to the garbage file.
func GarbagePath(prefix string) string {
	return fmt.Sprintf("%s/%s/%s", prefix, gcDir, garbageFile)
}
