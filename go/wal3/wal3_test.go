package wal3

import (
	"testing"
)

func TestLogPosition(t *testing.T) {
	t.Run("NewLogPosition", func(t *testing.T) {
		pos := NewLogPosition(42)
		if pos.Offset != 42 {
			t.Errorf("expected offset 42, got %d", pos.Offset)
		}
	})

	t.Run("Add", func(t *testing.T) {
		pos := NewLogPosition(10)
		newPos := pos.Add(5)
		if newPos.Offset != 15 {
			t.Errorf("expected offset 15, got %d", newPos.Offset)
		}
	})

	t.Run("Sub", func(t *testing.T) {
		pos := NewLogPosition(10)
		newPos := pos.Sub(3)
		if newPos.Offset != 7 {
			t.Errorf("expected offset 7, got %d", newPos.Offset)
		}
	})

	t.Run("Diff", func(t *testing.T) {
		pos1 := NewLogPosition(20)
		pos2 := NewLogPosition(15)
		diff := pos1.Diff(pos2)
		if diff != 5 {
			t.Errorf("expected diff 5, got %d", diff)
		}
	})

	t.Run("ContainsOffset", func(t *testing.T) {
		start := NewLogPosition(10)
		end := NewLogPosition(20)

		if !ContainsOffset(start, end, 10) {
			t.Error("expected 10 to be contained")
		}
		if !ContainsOffset(start, end, 15) {
			t.Error("expected 15 to be contained")
		}
		if ContainsOffset(start, end, 20) {
			t.Error("expected 20 to not be contained (exclusive)")
		}
		if ContainsOffset(start, end, 9) {
			t.Error("expected 9 to not be contained")
		}
	})
}

func TestFragmentSeqNo(t *testing.T) {
	t.Run("Bucket", func(t *testing.T) {
		tests := []struct {
			seqNo    FragmentSeqNo
			expected uint64
		}{
			{FragmentSeqNo(0), 0},
			{FragmentSeqNo(1), 0},
			{FragmentSeqNo(4095), 0},
			{FragmentSeqNo(4096), 4096},
			{FragmentSeqNo(8191), 4096},
			{FragmentSeqNo(8192), 8192},
		}

		for _, tc := range tests {
			bucket := tc.seqNo.Bucket()
			if bucket != tc.expected {
				t.Errorf("FragmentSeqNo(%d).Bucket() = %d, expected %d",
					tc.seqNo, bucket, tc.expected)
			}
		}
	})

	t.Run("Successor", func(t *testing.T) {
		seqNo := FragmentSeqNo(5)
		next, ok := seqNo.Successor()
		if !ok {
			t.Error("expected successor to be valid")
		}
		if next != FragmentSeqNo(6) {
			t.Errorf("expected successor 6, got %d", next)
		}
	})
}

func TestFragment(t *testing.T) {
	t.Run("PossiblyContainsPosition", func(t *testing.T) {
		frag := Fragment{
			Path:   "test/path",
			SeqNo:  FragmentSeqNo(1),
			Start:  NewLogPosition(10),
			Limit:  NewLogPosition(20),
			NumBytes: 100,
		}

		if !frag.PossiblyContainsPosition(NewLogPosition(10)) {
			t.Error("expected position 10 to be contained")
		}
		if !frag.PossiblyContainsPosition(NewLogPosition(15)) {
			t.Error("expected position 15 to be contained")
		}
		if frag.PossiblyContainsPosition(NewLogPosition(20)) {
			t.Error("expected position 20 to not be contained")
		}
		if frag.PossiblyContainsPosition(NewLogPosition(9)) {
			t.Error("expected position 9 to not be contained")
		}
	})
}

func TestPaths(t *testing.T) {
	t.Run("ManifestPath", func(t *testing.T) {
		path := ManifestPath("myprefix")
		expected := "myprefix/manifest/MANIFEST"
		if path != expected {
			t.Errorf("expected %s, got %s", expected, path)
		}
	})

	t.Run("UnprefixedSnapshotPath", func(t *testing.T) {
		checksum := NewSetsum()
		path := UnprefixedSnapshotPath(checksum)
		expected := "snapshot/SNAPSHOT." + checksum.Hexdigest()
		if path != expected {
			t.Errorf("expected %s, got %s", expected, path)
		}
	})

	t.Run("PrefixedFragmentPath", func(t *testing.T) {
		path := PrefixedFragmentPath("collection", FragmentSeqNo(1))
		expected := "collection/log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.parquet"
		if path != expected {
			t.Errorf("expected %s, got %s", expected, path)
		}
	})

	t.Run("ParseFragmentPath", func(t *testing.T) {
		path := "collection/log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.parquet"
		seqNo, err := ParseFragmentPath(path)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if seqNo != FragmentSeqNo(1) {
			t.Errorf("expected seqNo 1, got %d", seqNo)
		}
	})
}

func TestManifest(t *testing.T) {
	t.Run("NewEmptyManifest", func(t *testing.T) {
		m := NewEmptyManifest("test-writer")
		if m.Writer != "test-writer" {
			t.Errorf("expected writer 'test-writer', got '%s'", m.Writer)
		}
		if len(m.Fragments) != 0 {
			t.Error("expected empty fragments")
		}
		if len(m.Snapshots) != 0 {
			t.Error("expected empty snapshots")
		}
	})

	t.Run("NextFragmentSeqNo", func(t *testing.T) {
		m := NewEmptyManifest("test")
		seqNo, ok := m.NextFragmentSeqNo()
		if !ok {
			t.Error("expected next seqNo to be valid")
		}
		if seqNo != FragmentSeqNoBegin {
			t.Errorf("expected seqNo %d, got %d", FragmentSeqNoBegin, seqNo)
		}
	})

	t.Run("ApplyFragment", func(t *testing.T) {
		m := NewEmptyManifest("test")

		frag := Fragment{
			Path:     "test/path",
			SeqNo:    FragmentSeqNo(1),
			Start:    NewLogPosition(1),
			Limit:    NewLogPosition(10),
			NumBytes: 100,
			Checksum: NewSetsum(),
		}

		if !m.CanApplyFragment(&frag) {
			t.Error("expected fragment to be applicable")
		}

		m.ApplyFragment(frag)

		if len(m.Fragments) != 1 {
			t.Errorf("expected 1 fragment, got %d", len(m.Fragments))
		}
		if m.AccBytes != 100 {
			t.Errorf("expected accBytes 100, got %d", m.AccBytes)
		}
	})

	t.Run("OldestTimestamp", func(t *testing.T) {
		m := NewEmptyManifest("test")
		m.Fragments = []Fragment{
			{Start: NewLogPosition(10), Limit: NewLogPosition(20)},
			{Start: NewLogPosition(20), Limit: NewLogPosition(30)},
		}

		oldest := m.OldestTimestamp()
		if oldest.Offset != 10 {
			t.Errorf("expected oldest 10, got %d", oldest.Offset)
		}
	})

	t.Run("NextWriteTimestamp", func(t *testing.T) {
		m := NewEmptyManifest("test")
		m.Fragments = []Fragment{
			{Start: NewLogPosition(10), Limit: NewLogPosition(20)},
			{Start: NewLogPosition(20), Limit: NewLogPosition(30)},
		}

		next := m.NextWriteTimestamp()
		if next.Offset != 30 {
			t.Errorf("expected next 30, got %d", next.Offset)
		}
	})

	t.Run("ContainsPosition", func(t *testing.T) {
		m := NewEmptyManifest("test")
		m.Fragments = []Fragment{
			{Start: NewLogPosition(10), Limit: NewLogPosition(20)},
			{Start: NewLogPosition(20), Limit: NewLogPosition(30)},
		}

		if !m.ContainsPosition(NewLogPosition(15)) {
			t.Error("expected position 15 to be contained")
		}
		if !m.ContainsPosition(NewLogPosition(25)) {
			t.Error("expected position 25 to be contained")
		}
		if m.ContainsPosition(NewLogPosition(5)) {
			t.Error("expected position 5 to not be contained")
		}
		if m.ContainsPosition(NewLogPosition(35)) {
			t.Error("expected position 35 to not be contained")
		}
	})
}

func TestGarbage(t *testing.T) {
	t.Run("IsEmpty", func(t *testing.T) {
		g := &Garbage{
			FragmentsToDropStart: FragmentSeqNo(1),
			FragmentsToDropLimit: FragmentSeqNo(1),
		}
		if !g.IsEmpty() {
			t.Error("expected garbage to be empty")
		}

		g.FragmentsToDropLimit = FragmentSeqNo(5)
		if g.IsEmpty() {
			t.Error("expected garbage to not be empty")
		}
	})

	t.Run("PrefixedPathsToDelete", func(t *testing.T) {
		g := &Garbage{
			FragmentsToDropStart: FragmentSeqNo(1),
			FragmentsToDropLimit: FragmentSeqNo(3),
			SnapshotsToDrop: []SnapshotPointer{
				{PathToSnapshot: "snapshot/SNAPSHOT.abc123"},
			},
		}

		paths := g.PrefixedPathsToDelete("test")

		// Should have 2 fragment paths + 1 snapshot path
		if len(paths) != 3 {
			t.Errorf("expected 3 paths, got %d", len(paths))
		}
	})
}

func TestSnapshot(t *testing.T) {
	t.Run("NumBytes", func(t *testing.T) {
		s := &Snapshot{
			Fragments: []Fragment{
				{NumBytes: 100},
				{NumBytes: 200},
			},
		}

		if s.NumBytes() != 300 {
			t.Errorf("expected 300 bytes, got %d", s.NumBytes())
		}
	})

	t.Run("MinimumLogPosition", func(t *testing.T) {
		s := &Snapshot{
			Fragments: []Fragment{
				{Start: NewLogPosition(20), Limit: NewLogPosition(30)},
				{Start: NewLogPosition(10), Limit: NewLogPosition(20)},
			},
		}

		minPos := s.MinimumLogPosition()
		if minPos.Offset != 10 {
			t.Errorf("expected min position 10, got %d", minPos.Offset)
		}
	})

	t.Run("LimitingLogPosition", func(t *testing.T) {
		s := &Snapshot{
			Fragments: []Fragment{
				{Start: NewLogPosition(10), Limit: NewLogPosition(20)},
				{Start: NewLogPosition(20), Limit: NewLogPosition(30)},
			},
		}

		maxPos := s.LimitingLogPosition()
		if maxPos.Offset != 30 {
			t.Errorf("expected max position 30, got %d", maxPos.Offset)
		}
	})

	t.Run("ToPointer", func(t *testing.T) {
		checksum := NewSetsum()
		s := &Snapshot{
			Path:     "snapshot/SNAPSHOT.test",
			Depth:    1,
			Checksum: checksum,
			Fragments: []Fragment{
				{Start: NewLogPosition(10), Limit: NewLogPosition(20), NumBytes: 100},
			},
		}

		ptr := s.ToPointer()
		if ptr.PathToSnapshot != s.Path {
			t.Errorf("expected path %s, got %s", s.Path, ptr.PathToSnapshot)
		}
		if ptr.Depth != 1 {
			t.Errorf("expected depth 1, got %d", ptr.Depth)
		}
		if ptr.NumBytes != 100 {
			t.Errorf("expected numBytes 100, got %d", ptr.NumBytes)
		}
	})
}

func TestBackoff(t *testing.T) {
	t.Run("Next", func(t *testing.T) {
		backoff := NewExponentialBackoff(2000, 1500)

		d1 := backoff.Next()
		d2 := backoff.Next()
		d3 := backoff.Next()

		// Each subsequent delay should be larger (approximately)
		// Due to jitter, we can't guarantee exact values
		if d1 <= 0 {
			t.Error("expected positive delay")
		}
		if d3 < d1 {
			t.Error("expected delays to generally increase")
		}
	})

	t.Run("Reset", func(t *testing.T) {
		backoff := NewExponentialBackoff(2000, 1500)

		backoff.Next()
		backoff.Next()
		backoff.Reset()

		d1 := backoff.Next()
		backoff.Reset()
		d2 := backoff.Next()

		// After reset, delays should be similar (accounting for jitter)
		ratio := float64(d1) / float64(d2)
		if ratio < 0.1 || ratio > 10 {
			t.Errorf("expected similar delays after reset, got ratio %f", ratio)
		}
	})
}
