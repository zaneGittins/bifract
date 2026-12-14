package main

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"bifract/pkg/ingesttokens"
	"bifract/pkg/notifications"
	"bifract/pkg/storage"
	"bifract/pkg/storage/storagetest"
	"bifract/pkg/watermark"
)

var (
	insertInto = regexp.MustCompile(`(?is)\bINSERT\s+INTO\s+(\w+)`)
	updateOf   = regexp.MustCompile(`(?is)\bUPDATE\s+(\w+)\s+(?:\w+\s+)?SET\b`)
	deleteFrom = regexp.MustCompile(`(?is)\bDELETE\s+FROM\s+(\w+)`)
	doUpdate   = regexp.MustCompile(`(?is)\bON\s+CONFLICT\b.*\bDO\s+UPDATE\b`)
)

// writesOf names each table a statement writes and the privilege the write needs.
func writesOf(q string) [][2]string {
	var out [][2]string
	for _, m := range insertInto.FindAllStringSubmatch(q, -1) {
		out = append(out, [2]string{"INSERT", m[1]})
		if doUpdate.MatchString(q) {
			out = append(out, [2]string{"UPDATE", m[1]})
		}
	}
	for _, m := range updateOf.FindAllStringSubmatch(q, -1) {
		out = append(out, [2]string{"UPDATE", m[1]})
	}
	for _, m := range deleteFrom.FindAllStringSubmatch(q, -1) {
		out = append(out, [2]string{"DELETE", m[1]})
	}
	return out
}

// Every Postgres write the ingest tier makes runs as the least-privilege ingest role.
// A writer added to runIngestServer belongs here too, or its first write fails with
// "permission denied" in production only.
func TestIngestTierPostgresWritesAreGranted(t *testing.T) {
	pg, fake := storagetest.Postgres()
	ctx := context.Background()

	w := notifications.New(pg)
	w.Write("ingest.disk_pressure", "warning", "t", "m")
	w.WriteSustained("ingest.cpu_pressure", "warning", "t", "m", time.Minute)
	pub := watermark.NewPublisher(pg.DB(), watermark.Local, "ingest-test")
	pub.Publish(ctx)
	pub.Stop(ctx)
	ingesttokens.NewStorage(pg).UpdateUsageStats(ctx, "token", 1)
	pg.PublishSpoolStatus(ctx, storage.SpoolStatus{})

	seen := 0
	for _, c := range fake.Calls() {
		for _, w := range writesOf(c.Query) {
			seen++
			if !storage.IngestRoleCan(w[0], w[1]) {
				t.Errorf("ingest tier runs %s on %s, which %s is not granted:\n%s",
					w[0], w[1], storage.IngestPGRole, strings.TrimSpace(c.Query))
			}
		}
	}
	if seen == 0 {
		t.Fatal("no writes recorded; the test is not exercising anything")
	}
}
