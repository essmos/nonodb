package nonodb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestReadOps(t *testing.T) {
	if !isReadOp(map[string]any{"op": "find"}) {
		t.Fatal("find should be retryable")
	}
	if !isReadOp(map[string]any{"op": "batch"}) {
		t.Fatal("batch should be retryable")
	}
	if !isReadOp(map[string]any{"op": "sql"}) {
		t.Fatal("sql should be retryable")
	}
	if !isReadOp(map[string]any{"op": "search_all"}) {
		t.Fatal("search_all should be retryable")
	}
	if !isReadOp(map[string]any{"op": "explain_sql"}) {
		t.Fatal("explain_sql should be retryable")
	}
	if isReadOp(map[string]any{"op": "write_batch"}) {
		t.Fatal("write_batch must not be retried")
	}
	if isReadOp(map[string]any{"op": "insert"}) {
		t.Fatal("insert must not be retried")
	}
}

func TestDatabasePath(t *testing.T) {
	c := &Client{database: "app1"}
	if got := c.dataPath("/v1/exec"); got != "/app1/v1/exec" {
		t.Fatalf("dataPath = %q", got)
	}
	c.database = "default"
	if got := c.dataPath("/v1/exec"); got != "/v1/exec" {
		t.Fatalf("default dataPath = %q", got)
	}
}

func TestSQLWriteIsWrite(t *testing.T) {
	if !isWriteOp(map[string]any{"op": "sql", "query": "INSERT INTO c (x) VALUES (1)"}) {
		t.Fatal("SQL INSERT must be routed as a write")
	}
	if !isWriteOp(map[string]any{"op": "sql", "query": "/* c */ WITH x AS (SELECT 1) INSERT INTO c SELECT * FROM x"}) {
		t.Fatal("SQL CTE write must be routed as a write")
	}
	if isWriteOp(map[string]any{"op": "sql", "query": " -- c\n SELECT * FROM c"}) {
		t.Fatal("SQL SELECT must stay a read")
	}
}

func TestBatchWithWriteIsWrite(t *testing.T) {
	if !isWriteOp(map[string]any{"op": "batch", "ops": []map[string]any{
		{"op": "find"}, {"op": "insert"},
	}}) {
		t.Fatal("mixed batch must be routed as a write")
	}
	if isWriteOp(map[string]any{"op": "batch", "ops": []any{
		map[string]any{"op": "find"}, map[string]any{"op": "count"},
	}}) {
		t.Fatal("read-only batch must stay a read")
	}
}

func TestAggregateWriteClassification(t *testing.T) {
	if !isWriteOp(map[string]any{
		"op":       "aggregate",
		"pipeline": []any{map[string]any{"$out": "target"}},
	}) {
		t.Fatal("$out aggregate must be a write")
	}
	if !isWriteOp(map[string]any{
		"op":       "aggregate",
		"pipeline": []any{map[string]any{"$merge": map[string]any{"into": "target"}}},
	}) {
		t.Fatal("$merge aggregate must be a write")
	}
	if isWriteOp(map[string]any{
		"op":       "aggregate",
		"pipeline": []any{map[string]any{"$match": map[string]any{"x": 1}}},
	}) {
		t.Fatal("read aggregate must not be a write")
	}
}

func TestWriteRouting(t *testing.T) {
	var primaryWrites, replicaWrites atomic.Int64
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryWrites.Add(1)
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"inserted_id":"doc-1"}}`))
	}))
	defer primary.Close()

	var replicaURL string
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":          true,
				"replication": map[string]any{"write_url": primary.URL},
			})
			return
		}
		replicaWrites.Add(1)
		w.Header().Set("content-type", "application/json")
		w.Header().Set("location", primary.URL)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"ok":false,"error":{"code":"read_only","message":"replica","write_url":"` + primary.URL + `"}}`))
	}))
	defer replica.Close()
	replicaURL = replica.URL

	c := New(WithBaseURL(replicaURL), WithAutoPrimary(true), WithToken("test"))
	if _, err := c.Exec(context.Background(), map[string]any{"op": "insert", "coll": "c", "doc": map[string]any{"x": 1}}); err != nil {
		t.Fatal(err)
	}
	if got := primaryWrites.Load(); got != 1 {
		t.Fatalf("primary writes = %d", got)
	}
	if got := replicaWrites.Load(); got != 0 {
		t.Fatalf("replica writes = %d", got)
	}
}

func TestSearchAllUsesReadEndpoint(t *testing.T) {
	var reads atomic.Int64
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			return
		}
		reads.Add(1)
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"results":[{"_id":"doc-1"}]}}`))
	}))
	defer replica.Close()

	c := New(
		WithBaseURL(replica.URL),
		WithWriteURL("http://127.0.0.1:9"),
		WithToken("test"),
	)
	results, err := c.Collection("c").SearchAll(context.Background(), SearchAllOptions{
		Mode:  "lexical",
		Query: "coffee",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0]["_id"] != "doc-1" {
		t.Fatalf("results = %#v", results)
	}
	if got := reads.Load(); got != 1 {
		t.Fatalf("read endpoint requests = %d", got)
	}
}

func createCollectionPayload(t *testing.T, call func(*Client) error) map[string]any {
	t.Helper()
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"created":"c"}}`))
	}))
	defer server.Close()
	c := New(WithBaseURL(server.URL), WithToken("test"))
	if err := call(c); err != nil {
		t.Fatalf("create: %v", err)
	}
	return body
}

func TestCreateCollectionNeverSendsStorageProfile(t *testing.T) {
	for _, profile := range []string{"", "standard", "Standard", "columnar"} {
		profile := profile
		body := createCollectionPayload(t, func(c *Client) error {
			return c.CreateCollection(context.Background(), "c", profile)
		})
		if _, ok := body["profile"]; ok {
			t.Fatalf("profile %q sent as %v; storage type must not be selectable", profile, body["profile"])
		}
		if body["op"] != "create_collection" || body["coll"] != "c" {
			t.Fatalf("unexpected payload: %v", body)
		}
	}

	// Feature profiles stay explicit.
	body := createCollectionPayload(t, func(c *Client) error {
		return c.CreateCollection(context.Background(), "c", "vault")
	})
	if body["profile"] != "vault" {
		t.Fatalf("vault profile = %v", body["profile"])
	}
}

func TestCreateCollectionWithColumnarSendsSettingsOnly(t *testing.T) {
	body := createCollectionPayload(t, func(c *Client) error {
		return c.CreateCollectionWithColumnar(context.Background(), "c", map[string]any{
			"bucket_max_docs": float64(64),
		}, nil)
	})
	if _, ok := body["profile"]; ok {
		t.Fatalf("columnar create sent a profile: %v", body)
	}
	settings, ok := body["columnar"].(map[string]any)
	if !ok || settings["bucket_max_docs"] != float64(64) {
		t.Fatalf("columnar settings = %v", body["columnar"])
	}
}

func TestShardedCreateDefaultsToNoStorageProfile(t *testing.T) {
	body := createCollectionPayload(t, func(c *Client) error {
		return c.CreateShardedCollection(context.Background(), "c", ShardedCreateOptions{Shards: 3})
	})
	if _, ok := body["profile"]; ok {
		t.Fatalf("sharded create sent a profile: %v", body)
	}
	sharded, ok := body["sharded"].(map[string]any)
	if !ok || sharded["shards"] != float64(3) {
		t.Fatalf("sharded = %v", body["sharded"])
	}
}

func TestInsertReturnsObjectID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"inserted_id":{"$oid":"000000000000000000000001"}}}`))
	}))
	defer server.Close()

	c := New(WithBaseURL(server.URL), WithToken("test"))
	id, err := c.Collection("c").Insert(context.Background(), map[string]any{
		"_id": map[string]any{"$oid": "000000000000000000000001"},
	})
	if err != nil {
		t.Fatal(err)
	}
	oid, ok := id.(map[string]any)
	if !ok || oid["$oid"] != "000000000000000000000001" {
		t.Fatalf("inserted id = %#v", id)
	}
}

func TestInsertManyReturnsObjectIDsAndStrings(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"inserted_ids":["doc-1",{"$oid":"000000000000000000000001"}]}}`))
	}))
	defer server.Close()

	c := New(WithBaseURL(server.URL), WithToken("test"))
	ids, err := c.Collection("c").InsertMany(context.Background(), []any{
		map[string]any{"_id": "doc-1"},
		map[string]any{"_id": map[string]any{"$oid": "000000000000000000000001"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != "doc-1" {
		t.Fatalf("inserted ids = %#v", ids)
	}
	oid, ok := ids[1].(map[string]any)
	if !ok || oid["$oid"] != "000000000000000000000001" {
		t.Fatalf("object id = %#v", ids[1])
	}
}
