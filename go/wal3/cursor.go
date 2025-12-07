package wal3

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/thanos-io/objstore"
)

// CursorName is the name of a cursor.
type CursorName string

const (
	// CompactionCursor is the cursor for compaction.
	CompactionCursor CursorName = "compaction"

	// EmergencyCursor is the emergency cursor.
	EmergencyCursor CursorName = "emergency"
)

// CursorStore manages cursors for a log.
type CursorStore struct {
	options  CursorStoreOptions
	bucket   objstore.Bucket
	prefix   string
	writerID string
}

// CursorStoreConfig configures a CursorStore.
type CursorStoreConfig struct {
	Options  CursorStoreOptions
	Bucket   objstore.Bucket
	Prefix   string
	WriterID string
}

// NewCursorStore creates a new cursor store.
func NewCursorStore(cfg CursorStoreConfig) *CursorStore {
	return &CursorStore{
		options:  cfg.Options,
		bucket:   cfg.Bucket,
		prefix:   cfg.Prefix,
		writerID: cfg.WriterID,
	}
}

// Load loads a cursor by name.
func (cs *CursorStore) Load(ctx context.Context, name CursorName) (*Witness, error) {
	path := CursorPath(cs.prefix, string(name))

	r, err := cs.bucket.Get(ctx, path)
	if err != nil {
		if cs.bucket.IsObjNotFoundErr(err) {
			return nil, nil
		}
		return nil, err
	}
	defer r.Close()

	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}

	var cursor Cursor
	if err := json.Unmarshal(data, &cursor); err != nil {
		return nil, &CorruptCursorError{Message: err.Error()}
	}

	// Get ETag
	attrs, err := cs.bucket.Attributes(ctx, path)
	if err != nil {
		return nil, err
	}

	return &Witness{
		Cursor: cursor,
		ETag:   attrs.ETag,
	}, nil
}

// Save saves a cursor, using the witness for conditional update.
func (cs *CursorStore) Save(ctx context.Context, name CursorName, witness *Witness, newCursor *Cursor) error {
	path := CursorPath(cs.prefix, string(name))

	// If we have a witness, verify the current state hasn't changed
	if witness != nil && witness.ETag != "" {
		attrs, err := cs.bucket.Attributes(ctx, path)
		if err != nil && !cs.bucket.IsObjNotFoundErr(err) {
			return err
		}
		if attrs.ETag != witness.ETag {
			return ErrLogContentionDurable
		}
	}

	data, err := json.Marshal(newCursor)
	if err != nil {
		return &CorruptCursorError{Message: err.Error()}
	}

	return cs.bucket.Upload(ctx, path, newBytesReader(data))
}

// Delete deletes a cursor.
func (cs *CursorStore) Delete(ctx context.Context, name CursorName) error {
	path := CursorPath(cs.prefix, string(name))
	return cs.bucket.Delete(ctx, path)
}

// List lists all cursor names.
func (cs *CursorStore) List(ctx context.Context) ([]CursorName, error) {
	prefix := CursorPrefix(cs.prefix)

	var names []CursorName

	err := cs.bucket.Iter(ctx, prefix, func(name string) error {
		// Extract cursor name from path
		name = strings.TrimPrefix(name, prefix)
		name = strings.TrimSuffix(name, ".json")
		if name != "" {
			names = append(names, CursorName(name))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return names, nil
}

// LoadAll loads all cursors.
func (cs *CursorStore) LoadAll(ctx context.Context) (map[CursorName]*Witness, error) {
	names, err := cs.List(ctx)
	if err != nil {
		return nil, err
	}

	result := make(map[CursorName]*Witness)
	for _, name := range names {
		witness, err := cs.Load(ctx, name)
		if err != nil {
			return nil, err
		}
		if witness != nil {
			result[name] = witness
		}
	}

	return result, nil
}

// GetMinimumPosition returns the minimum cursor position across all cursors.
func (cs *CursorStore) GetMinimumPosition(ctx context.Context) (*LogPosition, error) {
	cursors, err := cs.LoadAll(ctx)
	if err != nil {
		return nil, err
	}

	if len(cursors) == 0 {
		return nil, nil
	}

	var minPos *LogPosition
	for _, witness := range cursors {
		if minPos == nil || witness.Cursor.Position.Offset < minPos.Offset {
			pos := witness.Cursor.Position
			minPos = &pos
		}
	}

	return minPos, nil
}

// UpdateCursor updates a cursor with optimistic concurrency.
func (cs *CursorStore) UpdateCursor(ctx context.Context, name CursorName, newPosition LogPosition) error {
	// Load current cursor
	witness, err := cs.Load(ctx, name)
	if err != nil {
		return err
	}

	newCursor := NewCursor(newPosition, cs.writerID)

	return cs.Save(ctx, name, witness, newCursor)
}

// CreateOrUpdateCursor creates or updates a cursor.
func (cs *CursorStore) CreateOrUpdateCursor(ctx context.Context, name CursorName, position LogPosition) error {
	witness, err := cs.Load(ctx, name)
	if err != nil {
		return err
	}

	newCursor := NewCursor(position, cs.writerID)

	return cs.Save(ctx, name, witness, newCursor)
}
