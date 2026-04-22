package geode

import (
	"context"
	"database/sql/driver"
	"fmt"
	"sync"

	"geodedb.com/geode/proto"
)

// Tx represents a database transaction.
type Tx struct {
	conn *Conn
	ctx  context.Context

	mu   sync.Mutex
	done bool
}

// Compile-time interface check.
var _ driver.Tx = (*Tx)(nil)

// Commit commits the transaction.
func (t *Tx) Commit() error {
	return t.finish(proto.NewCommitMessage(&proto.CommitRequest{}), "commit")
}

// Rollback rolls back the transaction.
func (t *Tx) Rollback() error {
	return t.finish(proto.NewRollbackMessage(&proto.RollbackRequest{}), "rollback")
}

// finish executes either COMMIT or ROLLBACK and cleans up the transaction state.
//
// R4 (2026-04-22): on transport-layer failure we still clear `inTx` and mark
// the Tx as done. The server-side stream-close hook (R3 in the server repo)
// will roll back the orphaned transaction, and leaving `inTx=true` on a
// doomed connection risks a spurious "transaction already in progress" if
// the caller reuses the connection before database/sql discards it.
func (t *Tx) finish(msg *proto.QuicClientMessage, opName string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.done {
		return ErrTxDone
	}

	t.conn.mu.Lock()
	defer t.conn.mu.Unlock()

	// Clear the session-level transaction flag on every exit path below
	// so the caller-observable state is consistent even when the
	// transport is dead.
	clearTxState := func() {
		t.done = true
		t.conn.inTx = false
		if t.conn.state == StateInTransaction {
			t.conn.state = StateIdle
		}
		t.conn.setGRPCTransactionStateLocked(false)
	}

	if t.conn.state == StateClosed {
		clearTxState()
		return driver.ErrBadConn
	}

	// Send COMMIT or ROLLBACK
	if err := t.conn.transport.SendProto(t.ctx, msg); err != nil {
		clearTxState()
		return err
	}

	// Read response
	resp, err := t.conn.transport.ReceiveProto(t.ctx)
	if err != nil {
		clearTxState()
		return err
	}

	// Check for expected response
	switch opName {
	case "commit":
		if resp.GetCommit() == nil {
			clearTxState()
			return fmt.Errorf("expected COMMIT response")
		}
	case "rollback":
		if resp.GetRollback() == nil {
			clearTxState()
			return fmt.Errorf("expected ROLLBACK response")
		}
	}

	clearTxState()
	return nil
}
