package geode

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"geodedb.com/geode/proto"
)

// cutReply sends a finite sequence of actual protocol frames. Once those
// run out the connection terminates, even when the request got through.
type cutReply struct {
	*mockTransport
	frames    []*proto.QuicServerMessage
	terminate error
}

func (c *cutReply) ReceiveProto(context.Context) (*proto.QuicServerMessage, error) {
	if len(c.frames) == 0 {
		return nil, c.terminate
	}
	f := c.frames[0]
	c.frames = c.frames[1:]
	return f, nil
}

type lostReplyConnector struct {
	opens      atomic.Int32
	statements atomic.Int32
	initial    []*proto.QuicServerMessage
}

func (c *lostReplyConnector) Driver() driver.Driver { return &registeredDriver }
func (c *lostReplyConnector) Connect(context.Context) (driver.Conn, error) {
	seq := c.opens.Add(1)
	reply := &countDispatch{cutReply: &cutReply{mockTransport: newMockTransport(), terminate: io.EOF}, count: &c.statements}
	if seq == 1 {
		reply.frames = c.initial
	} else {
		reply.frames = []*proto.QuicServerMessage{mockSchemaMsg([]string{"answer"}), mockPageMsg([][]string{{"done"}})}
	}
	return newConn(&Config{PageSize: 1}, reply), nil
}

type countDispatch struct {
	*cutReply
	count *atomic.Int32
}

func (c *countDispatch) SendProto(ctx context.Context, msg *proto.QuicClientMessage) error {
	if msg.GetExecute() != nil {
		c.count.Add(1)
	}
	return c.cutReply.SendProto(ctx, msg)
}

func assertUnknown(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, driver.ErrBadConn) || Classify(err) != RetryNever {
		t.Fatalf("ambiguous mutation returned %v (class %s)", err, Classify(err))
	}
}

func TestMutationLostReplyCannotBeReplayed(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		rows        bool
		frames      []*proto.QuicServerMessage
	}{
		{"write", "CREATE (:Item)", false, nil},
		{"write with result", "CREATE (n:Item) RETURN n", true, nil},
		{"reply interrupted after schema", "MATCH (n:Item) SET n.v = 3 RETURN n", true, []*proto.QuicServerMessage{mockSchemaMsg([]string{"n"})}},
		{"procedure", "CALL unknown.action()", false, nil},
		{"draining", "CREATE (n:Item) RETURN n", false, []*proto.QuicServerMessage{mockSchemaMsg([]string{"n"})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connector := &lostReplyConnector{initial: tc.frames}
			db := sql.OpenDB(connector)
			defer db.Close()
			err := Retry(t.Context(), DefaultRetryPolicy(), func(ctx context.Context) error {
				if tc.rows {
					rows, err := db.QueryContext(ctx, tc.query)
					if rows != nil {
						_ = rows.Close()
					}
					return err
				}
				_, err := db.ExecContext(ctx, tc.query)
				return err
			})
			assertUnknown(t, err)
			if connector.statements.Load() != 1 || connector.opens.Load() != 1 {
				t.Fatalf("replayed a mutation %d times over %d connections", connector.statements.Load(), connector.opens.Load())
			}
			var value string
			if err := db.QueryRowContext(t.Context(), "RETURN 'done'").Scan(&value); err != nil || value != "done" || connector.opens.Load() != 2 {
				t.Fatal("next read needs a clean connection", err)
			}
		})
	}
}

func TestReadLostReplyCanMoveToNewConnection(t *testing.T) {
	connector := &lostReplyConnector{}
	db := sql.OpenDB(connector)
	defer db.Close()
	var value string
	if err := db.QueryRowContext(t.Context(), "RETURN 'done'").Scan(&value); err != nil || value != "done" || connector.statements.Load() != 2 {
		t.Fatal("safe query did not recover", err)
	}
}

func TestCommitAndSendOutcomes(t *testing.T) {
	for _, err := range []error{io.EOF, context.Canceled, &TransportError{Op: "read", cause: io.EOF}, driver.ErrBadConn} {
		wire := &cutReply{mockTransport: newMockTransport(), terminate: err}
		conn := newConn(&Config{PageSize: 1}, wire)
		assertUnknown(t, newTxOnConn(conn).Commit())
		assertConnFailed(t, conn)
		transport := newMockTransport()
		transport.sendErr = err
		stmt, prepErr := newTestConn(transport).Prepare("MATCH (n) DETACH DELETE n")
		if prepErr != nil {
			t.Fatal(prepErr)
		}
		_, execErr := stmt.(driver.StmtExecContext).ExecContext(t.Context(), nil)
		assertUnknown(t, execErr)
		if errors.Is(err, context.Canceled) && !errors.Is(execErr, context.Canceled) {
			t.Fatal("lost caller cancellation")
		}
	}
}

func TestIncompletePageNeverSignalsSuccess(t *testing.T) {
	for _, query := range []string{"MATCH (n) RETURN n", "CREATE (n) RETURN n"} {
		first := mockPageMsg([][]string{{"one"}})
		first.GetExecute().GetPage().Final = false
		connector := &lostReplyConnector{initial: []*proto.QuicServerMessage{mockSchemaMsg([]string{"n"}), first}}
		db := sql.OpenDB(connector)
		rows, err := db.QueryContext(t.Context(), query)
		if err != nil {
			t.Fatal(err)
		}
		var text string
		if !rows.Next() || rows.Scan(&text) != nil || text != "one" || rows.Next() {
			t.Fatal("unexpected pages")
		}
		if !errors.Is(rows.Err(), io.ErrUnexpectedEOF) {
			t.Fatalf("truncated cursor reported %v", rows.Err())
		}
		if IsMutatingStatement(query) {
			assertUnknown(t, rows.Err())
		}
		if connector.statements.Load() != 1 {
			t.Fatal("repeated a partial result")
		}
		_ = rows.Close()
		_ = db.Close()
	}
}

func TestIncompleteSchemaRequiresResultPage(t *testing.T) {
	for _, msg := range []*proto.QuicServerMessage{mockMetricsMsg(), mockHeartbeatMsg(), mockSchemaMsg([]string{"again"})} {
		wire := newMockTransport()
		wire.push(mockSchemaMsg([]string{"id"}))
		wire.push(msg)
		conn := newTestConn(wire)
		rows, err := conn.QueryContext(t.Context(), "MATCH (n) RETURN n.id", nil)
		if rows != nil {
			_ = rows.Close()
		}
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal("schema without data completion", err)
		}
		assertConnFailed(t, conn)
	}
}
