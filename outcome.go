package geode

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
)

// ErrOutcomeUnknown means a write or COMMIT may have executed. Read the
// authoritative result or reconcile by an application idempotency key before
// taking further action. Neither database/sql nor Retry may replay the write.
var ErrOutcomeUnknown = errors.New("geode: write outcome unknown, check the result before trying again")

// afterDispatch applies only once the request has been handed to the wire.
// Before that point, the caller can still move to a new connection safely.
// A failed connection is separately retired by Conn.IsValid. ErrBadConn
// would additionally tell database/sql to execute the operation again.
func afterDispatch(query string, cause error) error {
	if IsMutatingStatement(query) {
		return unknownOutcome(cause)
	}
	return transportErrBadConn(cause)
}

func unknownOutcome(cause error) error {
	// A transport may wrap driver.ErrBadConn. Retaining that sentinel anywhere
	// in the error tree would re-enable automatic replay.
	if errors.Is(cause, driver.ErrBadConn) {
		return fmt.Errorf("%w: %v", ErrOutcomeUnknown, cause)
	}
	return fmt.Errorf("%w: %w", ErrOutcomeUnknown, cause)
}

// A missing page must never look like successful exhaustion to sql.Rows.
func (r *Rows) incomplete(err error) error {
	if errors.Is(err, io.EOF) {
		err = fmt.Errorf("geode: incomplete result: %w", io.ErrUnexpectedEOF)
	}
	if r.mutating {
		return unknownOutcome(err)
	}
	return err
}
