//go:build integration

package geode

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"
)

// A user interface will usually serialize this position to an opaque token.
// The driver's half of the contract ends at an exact typed scan and rebind.
// A floating-point round trip aliases the two adjacent values around 2^53.
func TestIntegration_CursorIntegersAndProvenance(t *testing.T) {
	db := openTestDB(t)
	const clearQuery = "MATCH (p:Position214) DETACH DELETE p"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, clearQuery); err != nil {
		t.Fatal(err)
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if _, err := db.ExecContext(clean, clearQuery); err != nil {
			t.Error(err)
		}
	}()
	want := []int64{-(1 << 53) - 1, -1, 0, 1 << 53, 1<<53 + 1, math.MaxInt64}
	for _, v := range want {
		if _, err := db.ExecContext(ctx, "CREATE (p:Position214 {seq: ?, source_ref: ?, revision: ?})", v, "reviewed", int64(1<<53+1)); err != nil {
			t.Fatal(err)
		}
	}
	type reference struct {
		Seq      int64
		Source   string
		Revision int64
	}
	var got []int64
	after := int64(math.MinInt64)
	for i := 0; i <= len(want)/2; i++ {
		rows, err := db.QueryContext(ctx, "MATCH (p:Position214) WHERE p.seq > ? RETURN p.seq, p.source_ref, p.revision ORDER BY p.seq LIMIT 2", after)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for rows.Next() {
			var r reference
			if err := rows.Scan(&r.Seq, &r.Source, &r.Revision); err != nil {
				_ = rows.Close()
				t.Fatal(err)
			}
			if count >= 2 || r.Seq <= after || r.Source != "reviewed" || r.Revision != 1<<53+1 {
				_ = rows.Close()
				t.Fatalf("invalid projection at page %d: %+v", i, r)
			}
			got = append(got, r.Seq)
			after = r.Seq
			count++
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("positions %v want %v", got, want)
	}
}
