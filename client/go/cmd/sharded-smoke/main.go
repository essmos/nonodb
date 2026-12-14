// T27 Go client smoke: sharded creation, metadata, cursor paging, batch lookup
// order and typed errors on a real 3-shard collection.
//
// Run against a live daemon:
//
//	NONODB_SOCK=/path/to/nonodb.sock go run ./cmd/sharded-smoke
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"time"

	nonodb "github.com/essmos/nonodb/client/go"
)

const (
	rows   = 40
	shards = 3
)

func pad(i int) string { return fmt.Sprintf("n%03d", i) }

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db := nonodb.New()
	if !db.Health(ctx) {
		log.Fatal("daemon is not healthy")
	}

	name := fmt.Sprintf("go_sharded_%d", time.Now().UnixNano())
	err := db.CreateShardedCollection(ctx, name, nonodb.ShardedCreateOptions{
		Shards:   shards,
		ShardKey: "hash",
		Columnar: map[string]any{
			"bucket_max_docs": 64, "bucket_max_bytes": 65536, "compression": "max",
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_, _ = db.Exec(context.Background(), map[string]any{"op": "drop_collection", "coll": name})
	}()
	docs := db.Collection(name)

	batch := make([]any, 0, rows)
	for i := 0; i < rows; i++ {
		batch = append(batch, map[string]any{"_id": pad(i), "g": fmt.Sprintf("g%d", i%5), "n": i})
	}
	if _, err := docs.InsertMany(ctx, batch); err != nil {
		log.Fatal(err)
	}

	// -- metadata ---------------------------------------------------
	info, err := db.CollectionInfo(ctx, name)
	if err != nil || info == nil {
		log.Fatalf("collection_info: %v %v", info, err)
	}
	if !info.Sharded || info.ShardCount != shards || info.CatalogVersion == 0 {
		log.Fatalf("sharded metadata: %+v", info)
	}

	// -- find / count / aggregate -----------------------------------
	if n, err := docs.Count(ctx, nil); err != nil || n != rows {
		log.Fatalf("count: %d %v", n, err)
	}
	limit := int64(5)
	ordered, err := docs.Find(ctx, nonodb.FindQuery{
		Filter: map[string]any{}, Sort: []nonodb.SortField{{Field: "_id", Direction: 1}}, Limit: &limit,
	})
	if err != nil || len(ordered) != 5 || ordered[0]["_id"] != pad(0) {
		log.Fatalf("find: %v %v", ordered, err)
	}
	grouped, err := docs.Aggregate(ctx, []any{
		map[string]any{"$match": map[string]any{"n": map[string]any{"$gte": rows - 2}}},
		map[string]any{"$group": map[string]any{"_id": nil, "n": map[string]any{"$sum": 1}}},
	})
	if err != nil || len(grouped) != 1 || grouped[0]["n"] != float64(2) {
		log.Fatalf("aggregate: %v %v", grouped, err)
	}

	// -- cursor paging over shards ----------------------------------
	cursorLimit := int64(rows)
	cursor, err := docs.FindCursor(ctx, nonodb.FindQuery{
		Filter: map[string]any{}, Sort: []nonodb.SortField{{Field: "_id", Direction: 1}}, Limit: &cursorLimit,
	}, nonodb.CursorOptions{BatchSize: 7})
	if err != nil {
		log.Fatal(err)
	}
	if cursor.ResumeToken() == "" {
		log.Fatal("cursor has no resume token")
	}
	var seen []string
	pages := 0
	for {
		page, err := cursor.NextBatch(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		pages++
		for _, doc := range page {
			seen = append(seen, doc["_id"].(string))
		}
	}
	if _, err := cursor.Close(ctx); err != nil {
		log.Fatal(err)
	}
	if len(seen) != rows || pages < 2 {
		log.Fatalf("cursor page count: %d docs in %d pages", len(seen), pages)
	}
	for i, id := range seen {
		if id != pad(i) {
			log.Fatalf("cursor order at %d: %q", i, id)
		}
	}
	if unique := uniqueStrings(seen); len(unique) != rows {
		log.Fatalf("cursor returned %d unique ids, want %d", len(unique), rows)
	}

	aggCursor, err := docs.AggregateCursor(ctx, []any{
		map[string]any{"$match": map[string]any{"n": map[string]any{"$lt": 12}}},
	}, nonodb.CursorOptions{BatchSize: 5})
	if err != nil {
		log.Fatal(err)
	}
	var aggIDs []string
	for {
		page, err := aggCursor.NextBatch(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, doc := range page {
			aggIDs = append(aggIDs, doc["_id"].(string))
		}
	}
	if _, err := aggCursor.Close(ctx); err != nil {
		log.Fatal(err)
	}
	sort.Strings(aggIDs)
	if len(aggIDs) != 12 || aggIDs[0] != pad(0) || aggIDs[11] != pad(11) {
		log.Fatalf("aggregate cursor: %v", aggIDs)
	}

	// -- batch lookup keeps caller order ---------------------------
	var wanted []string
	for i := 0; i < rows; i += 4 {
		wanted = append(wanted, pad(i))
	}
	wanted = append(wanted, "missing", pad(1))
	lookedUp, err := docs.Lookup(ctx, "_id", stringSliceToAny(wanted), nonodb.LookupOptions{})
	if err != nil || len(lookedUp) != len(wanted) {
		log.Fatalf("lookup: %d %v", len(lookedUp), err)
	}
	if lookedUp[len(wanted)-2] != nil {
		log.Fatal("missing id must be null")
	}
	if lookedUp[len(wanted)-1]["_id"] != pad(1) {
		log.Fatalf("lookup order tail: %v", lookedUp[len(wanted)-1])
	}
	var gotIDs []string
	for _, doc := range lookedUp {
		if doc != nil {
			gotIDs = append(gotIDs, doc["_id"].(string))
		}
	}
	var wantIDs []string
	for _, id := range wanted {
		if id != "missing" {
			wantIDs = append(wantIDs, id)
		}
	}
	if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
		log.Fatalf("lookup order: %v != %v", gotIDs, wantIDs)
	}

	// -- typed errors ----------------------------------------------
	_, err = db.WriteBatch(ctx, []map[string]any{
		{"op": "insert", "coll": name, "doc": map[string]any{"_id": "wb1"}},
		{"op": "insert", "coll": name, "doc": map[string]any{"_id": "wb2"}},
	})
	var apiErr *nonodb.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "unsupported_operation" || !apiErr.IsUnsupported() {
		log.Fatalf("write_batch must reject with unsupported_operation, got %v", err)
	}
	supported, err := db.ShardingCapability(ctx, name, "find")
	if err != nil || supported["supported"] != true {
		log.Fatalf("sharding_capability(find): %v %v", supported, err)
	}
	_, err = db.ShardingCapability(ctx, name, "watch")
	if !errors.As(err, &apiErr) || !apiErr.IsUnsupported() {
		log.Fatalf("sharding_capability(watch): %v", err)
	}

	caps, err := db.Capabilities(ctx)
	if err != nil {
		log.Fatal(err)
	}
	features, _ := caps["features"].(map[string]any)
	sharding, _ := features["sharding"].(map[string]any)
	if sharding["enabled"] != true {
		log.Fatalf("capabilities.features.sharding: %v", sharding)
	}

	fmt.Printf("go T27 sharded smoke: ok (%s)\n", name)
}

func uniqueStrings(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		out[value] = struct{}{}
	}
	return out
}

func stringSliceToAny(values []string) []any {
	out := make([]any, len(values))
	for i, value := range values {
		out[i] = value
	}
	return out
}
