// Package wal3 provides a Write-Ahead Log implementation backed by object storage.
package wal3

import (
	"errors"
	"fmt"
)

// Error types for WAL3 operations.
var (
	// ErrSuccess indicates a successful operation.
	ErrSuccess = errors.New("success")

	// ErrUninitializedLog indicates the log has not been initialized.
	ErrUninitializedLog = errors.New("uninitialized log")

	// ErrAlreadyInitialized indicates the log has already been initialized.
	ErrAlreadyInitialized = errors.New("already initialized log")

	// ErrGarbageCollected indicates the scanned region has been garbage collected.
	ErrGarbageCollected = errors.New("scanned region is garbage collected")

	// ErrLogContentionDurable indicates log contention occurred but data is durable.
	ErrLogContentionDurable = errors.New("log contention, but your data is durable")

	// ErrLogContentionRetry indicates log contention occurred and the operation may be retried.
	ErrLogContentionRetry = errors.New("log contention, and your operation may be retried")

	// ErrLogContentionFailure indicates log contention with ambiguous durability state.
	ErrLogContentionFailure = errors.New("log contention, and your data may or may not be durable")

	// ErrLogFull indicates the log is full.
	ErrLogFull = errors.New("the log is full")

	// ErrLogClosed indicates the log is closed.
	ErrLogClosed = errors.New("the log is closed")

	// ErrEmptyBatch indicates an empty batch was passed to append.
	ErrEmptyBatch = errors.New("an empty batch was passed to append")

	// ErrBackoff indicates exponential backoff should be performed.
	ErrBackoff = errors.New("perform exponential backoff and retry")

	// ErrNoSuchCursor indicates a cursor was not found.
	ErrNoSuchCursor = errors.New("missing cursor")
)

// InternalError represents an internal, otherwise unclassifiable error.
type InternalError struct {
	File string
	Line int
}

func (e *InternalError) Error() string {
	return fmt.Sprintf("an internal, otherwise unclassifiable error (%s:%d)", e.File, e.Line)
}

// NewInternalError creates a new internal error.
func NewInternalError(file string, line int) *InternalError {
	return &InternalError{File: file, Line: line}
}

// CorruptManifestError indicates a corrupt manifest.
type CorruptManifestError struct {
	Message string
}

func (e *CorruptManifestError) Error() string {
	return fmt.Sprintf("corrupt manifest: %s", e.Message)
}

// CorruptFragmentError indicates a corrupt fragment.
type CorruptFragmentError struct {
	Message string
}

func (e *CorruptFragmentError) Error() string {
	return fmt.Sprintf("corrupt fragment: %s", e.Message)
}

// CorruptCursorError indicates a corrupt cursor.
type CorruptCursorError struct {
	Message string
}

func (e *CorruptCursorError) Error() string {
	return fmt.Sprintf("corrupt cursor: %s", e.Message)
}

// CorruptGarbageError indicates corrupt garbage data.
type CorruptGarbageError struct {
	Message string
}

func (e *CorruptGarbageError) Error() string {
	return fmt.Sprintf("corrupt garbage: %s", e.Message)
}

// GarbageCollectionError indicates a garbage collection error.
type GarbageCollectionError struct {
	Message string
}

func (e *GarbageCollectionError) Error() string {
	return fmt.Sprintf("garbage collection: %s", e.Message)
}

// MissingFragmentSequenceNumberError indicates a missing fragment sequence number.
type MissingFragmentSequenceNumberError struct {
	Path string
}

func (e *MissingFragmentSequenceNumberError) Error() string {
	return fmt.Sprintf("could not find FSN in path: %s", e.Path)
}
