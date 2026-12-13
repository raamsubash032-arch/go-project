package broker

import (
	"errors"
	"fmt"
)

// Errors callers can branch on with errors.Is. The server maps each to a gRPC
// status code (see internal/server).
var (
	ErrInvalidArgument  = errors.New("invalid argument")
	ErrTopicExists      = errors.New("topic already exists")
	ErrUnknownTopic     = errors.New("unknown topic")
	ErrUnknownPartition = errors.New("unknown partition")
	ErrClosed           = errors.New("broker closed")

	// ErrAlreadyApplied: a replayed Raft entry that this broker already
	// applied before a restart. Expected during replay, not a failure.
	ErrAlreadyApplied = errors.New("raft entry already applied")
	// ErrAlreadyAppliedGone: already applied, but the record has since been
	// deleted by retention, so its offset is unknown.
	ErrAlreadyAppliedGone = errors.New("raft entry already applied; record deleted by retention")

	// Consumer groups.
	ErrUnknownMember   = errors.New("unknown group member") // expired or never joined: rejoin
	ErrStaleGeneration = errors.New("stale generation")     // a rebalance happened: refresh assignment
	ErrNotAssigned     = errors.New("partition not assigned to this member")
)

// errorf wraps a sentinel error with context, keeping errors.Is working.
func errorf(sentinel error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", sentinel, fmt.Sprintf(format, args...))
}
