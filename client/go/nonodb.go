// Package nonodb is a thin Go client for nonodb.
//
// It speaks HTTP/JSON to nonodb-daemon. By default it reads NONODB_SOCK and
// uses a Unix socket on Unix, or NONODB_URL and uses TCP on Windows. Set a base
// URL to use TCP/TLS explicitly.
package nonodb

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Slightly above the server lookup result cap to leave room for the JSON envelope.
const maxResponseBytes = 80 << 20

// APIError is an error returned by the daemon.
type APIError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	WriteURL   string `json:"write_url,omitempty"`
	StatusCode int    `json:"-"`
}

func (e *APIError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("%s: %s (HTTP %d)", e.Code, e.Message, e.StatusCode)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// IsUnsupported reports the daemon's typed sharded refusal. The same code is
// returned by Python, Node.js and Rust clients and by the HTTP API.
func (e *APIError) IsUnsupported() bool {
	return e.Code == "unsupported_operation" || e.Code == "cross_shard"
}

// BatchEntry is one result from Batch or WriteBatch.
type BatchEntry struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *APIError       `json:"error,omitempty"`
}

// UpdateOptions controls Update and UpdateResult.
type UpdateOptions struct {
	Multi  bool
	Upsert bool
}

// UpdateResult is returned by UpdateResult.
type UpdateResult struct {
	Matched    int64 `json:"matched"`
	Modified   int64 `json:"modified"`
	UpsertedID any   `json:"upserted_id"`
}

// SortField is one sort key in a FindQuery.
type SortField struct {
	Field     string
	Direction int // 1 for ascending, -1 for descending
}

// FindQuery describes a find operation.
type FindQuery struct {
	Filter     map[string]any
	Projection map[string]any
	Sort       []SortField
	Skip       int64
	Limit      *int64
	Comment    *string
	MaxTimeMS  *int64
	Hint       any
}

// QueryOptions controls aggregation/query execution. Durability applies to
// terminal $out/$merge aggregation writes.
type QueryOptions struct {
	Comment    *string
	MaxTimeMS  *int64
	Durability *string
}

// ShardedCreateOptions controls CreateShardedCollection. Zero values keep the
// daemon defaults (10 shards, hash key, columnar profile).
type ShardedCreateOptions struct {
	Shards     uint32
	ShardKey   string
	MapSize    uint64
	Profile    string
	Columnar   map[string]any
	Timeseries map[string]any
	TTLSeconds *uint64
}

// CursorOptions controls FindCursor/AggregateCursor paging.
type CursorOptions struct {
	Limit     *int64
	BatchSize int64
	Comment   *string
	MaxTimeMS *int64
}

// CollectionInfo is the daemon's metadata entry for one collection. Sharded is
// always present (true or false) so callers need no missing-field branch.
type CollectionInfo struct {
	Name           string         `json:"name"`
	Profile        string         `json:"profile"`
	Sharded        bool           `json:"sharded"`
	ShardCount     int            `json:"shard_count,omitempty"`
	ShardKey       string         `json:"shard_key,omitempty"`
	CatalogVersion uint64         `json:"catalog_version,omitempty"`
	RoutingEpoch   uint64         `json:"routing_epoch,omitempty"`
	Health         map[string]any `json:"health,omitempty"`
}

// CollectionsInfo is the full list_collections result.
type CollectionsInfo struct {
	Collections    []string
	CollectionInfo []CollectionInfo
}

// FindOneOptions controls FindOneWithOptions.
type FindOneOptions struct {
	Projection map[string]any
	Comment    *string
	MaxTimeMS  *int64
	Hint       any
}

// IndexOptions controls CreateIndex.
type IndexOptions struct {
	Unique  bool
	Include []string
}

// SearchOptions controls Search.
type SearchOptions struct {
	Filter map[string]any
	Skip   int64
	Limit  int64
}

// SearchAllOptions controls SearchAll.
type SearchAllOptions struct {
	Mode        string
	Query       string
	Fields      []string
	Vector      []float32
	VectorField string
	Filter      map[string]any
	Skip        int64
	Limit       int64
	MaxDistance int
	RRFK        int
}

// FuzzyOptions controls Fuzzy.
type FuzzyOptions struct {
	MaxDistance int
	Filter      map[string]any
	Limit       int64
}

// VectorOptions controls VectorSearch.
type VectorOptions struct {
	Filter map[string]any
	Skip   int64
	Limit  int64
}

// LookupOptions controls Lookup.
type LookupOptions struct {
	Fields     []string
	Projection map[string]any
}

// LookupJoinOptions controls LookupJoin. Empty fields use the defaults
// ForeignBy "_id", AsField "joined", and ChunkSize 1000.
type LookupJoinOptions struct {
	LocalField string
	ForeignBy  any
	AsField    string
	Fields     []string
	Projection map[string]any
	ChunkSize  int
}

// WatchOptions controls Watch.
type WatchOptions struct {
	After      string
	Limit      int
	TimeoutMs  int
	Types      []string
	Filter     map[string]any
	Projection map[string]any
}

// WatchBatch is one long-poll batch from an append-only event collection.
type WatchBatch struct {
	Events    []map[string]any `json:"events"`
	Next      string           `json:"next"`
	TimedOut  bool             `json:"timed_out"`
	HasMore   bool             `json:"has_more"`
	Truncated bool             `json:"truncated"`
	Oldest    string           `json:"oldest"`
}

// VectorIndex describes a vector index.
type VectorIndex struct {
	Field  string `json:"field"`
	Dims   int    `json:"dims"`
	Metric string `json:"metric"`
	Format int    `json:"format"`
}

// Cursor is a bounded server-side cursor over a single or sharded collection.
// The daemon mints the page order and the resume token, so a sharded
// collection pages exactly like a single store. Close it when stopping early.
type Cursor struct {
	client      *Client
	cursorID    uint64
	resumeToken string
	batchSize   int64
	docs        []map[string]any
	hasMore     bool
	closed      bool
}

// CursorID is the server-side cursor identifier.
func (c *Cursor) CursorID() uint64 { return c.cursorID }

// ResumeToken is the opaque token for the current page.
func (c *Cursor) ResumeToken() string { return c.resumeToken }

// NextBatch returns the next page, or nil once the cursor is exhausted.
func (c *Cursor) NextBatch(ctx context.Context) ([]map[string]any, error) {
	if len(c.docs) > 0 {
		docs := c.docs
		c.docs = nil
		return docs, nil
	}
	if !c.hasMore || c.closed {
		return nil, nil
	}
	payload := map[string]any{"op": "get_more", "cursor_id": c.cursorID}
	if c.batchSize > 0 {
		payload["batch_size"] = c.batchSize
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	page, err := decodeCursorPage(raw)
	if err != nil {
		return nil, err
	}
	c.resumeToken = page.resumeToken
	c.docs = page.docs
	c.hasMore = page.hasMore && len(page.docs) > 0
	docs := c.docs
	c.docs = nil
	return docs, nil
}

// Next returns the next document and false when the cursor is exhausted.
func (c *Cursor) Next(ctx context.Context) (map[string]any, bool, error) {
	for len(c.docs) == 0 {
		if !c.hasMore || c.closed {
			return nil, false, nil
		}
		if _, err := c.NextBatch(ctx); err != nil {
			return nil, false, err
		}
	}
	doc := c.docs[0]
	c.docs = c.docs[1:]
	return doc, true, nil
}

// Close releases the server-side cursor.
func (c *Cursor) Close(ctx context.Context) (bool, error) {
	if c.closed {
		return false, nil
	}
	c.closed = true
	c.docs = nil
	c.hasMore = false
	raw, err := c.client.execRaw(ctx, map[string]any{"op": "close_cursor", "cursor_id": c.cursorID})
	if err != nil {
		return false, err
	}
	var result struct {
		Closed bool `json:"closed"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return false, err
	}
	return result.Closed, nil
}

type cursorPage struct {
	cursorID    uint64
	resumeToken string
	docs        []map[string]any
	hasMore     bool
}

func decodeCursorPage(raw json.RawMessage) (cursorPage, error) {
	var page struct {
		CursorID    uint64           `json:"cursor_id"`
		ResumeToken string           `json:"resume_token"`
		Docs        []map[string]any `json:"docs"`
		HasMore     bool             `json:"has_more"`
	}
	if err := decodeInto(raw, &page); err != nil {
		return cursorPage{}, err
	}
	return cursorPage{
		cursorID:    page.CursorID,
		resumeToken: page.ResumeToken,
		docs:        page.Docs,
		hasMore:     page.HasMore,
	}, nil
}

type config struct {
	socketPath  string
	baseURL     string
	database    string
	token       string
	timeout     time.Duration
	verify      bool
	clientCert  string
	clientKey   string
	caCert      string
	writeURL    string
	autoPrimary bool
}

// Option configures a Client.
type Option func(*config)

// WithSocketPath connects through a Unix domain socket.
func WithSocketPath(path string) Option {
	return func(c *config) { c.socketPath = path }
}

// WithBaseURL connects through HTTP over TCP/TLS. It takes precedence over a
// socket path.
func WithBaseURL(url string) Option {
	return func(c *config) { c.baseURL = strings.TrimRight(url, "/") }
}

// WithDatabase selects a database inside a multi-database daemon.
func WithDatabase(database string) Option {
	return func(c *config) { c.database = database }
}

// WithToken sets the bearer token.
func WithToken(token string) Option {
	return func(c *config) { c.token = token }
}

// WithTimeout sets the HTTP timeout.
func WithTimeout(timeout time.Duration) Option {
	return func(c *config) { c.timeout = timeout }
}

// WithTLSVerify enables or disables certificate verification.
func WithTLSVerify(verify bool) Option {
	return func(c *config) { c.verify = verify }
}

// WithTLSClientCert configures a client certificate and key for mutual TLS.
func WithTLSClientCert(certFile, keyFile string) Option {
	return func(c *config) {
		c.clientCert = certFile
		c.clientKey = keyFile
	}
}

// WithTLSCA configures a custom CA bundle for server and client validation.
func WithTLSCA(caFile string) Option {
	return func(c *config) { c.caCert = caFile }
}

// WithWriteURL routes writes to a separate primary endpoint while reads keep
// using the configured socket or base URL.
func WithWriteURL(url string) Option {
	return func(c *config) { c.writeURL = strings.TrimRight(url, "/") }
}

// WithAutoPrimary discovers the write endpoint from the connected replica
// (`/readyz`) and retries a write once after an explicit read_only response.
func WithAutoPrimary(enabled bool) Option {
	return func(c *config) { c.autoPrimary = enabled }
}

// writeRoute holds the optional primary endpoint used for writes.
type writeRoute struct {
	mu      sync.RWMutex
	baseURL string
	http    *http.Client
}

// Client is a thin nonodb client. It is safe for concurrent use.
type Client struct {
	baseURL     string
	database    string
	token       string
	vaultTenant string
	vaultKeyID  string
	vaultKey    string
	http        *http.Client
	write       *writeRoute
	autoPrimary bool
	tlsConfig   *tls.Config
	timeout     time.Duration
	initErr     error
}

// New creates a client. Defaults come from NONODB_SOCK, NONODB_URL,
// NONODB_TOKEN, NONODB_TIMEOUT, and NONODB_TLS_VERIFY.
func New(options ...Option) *Client {
	cfg := config{
		socketPath:  os.Getenv("NONODB_SOCK"),
		baseURL:     strings.TrimRight(os.Getenv("NONODB_URL"), "/"),
		database:    os.Getenv("NONODB_DB"),
		token:       os.Getenv("NONODB_TOKEN"),
		timeout:     envTimeout(),
		verify:      envVerify(),
		clientCert:  os.Getenv("NONODB_TLS_CLIENT_CERT"),
		clientKey:   os.Getenv("NONODB_TLS_CLIENT_KEY"),
		caCert:      os.Getenv("NONODB_TLS_CA"),
		writeURL:    strings.TrimRight(os.Getenv("NONODB_WRITE_URL"), "/"),
		autoPrimary: envBool("NONODB_AUTO_PRIMARY"),
	}
	for _, option := range options {
		option(&cfg)
	}

	tlsConfig := &tls.Config{InsecureSkipVerify: !cfg.verify} //nolint:gosec
	var initErr error
	if cfg.caCert != "" {
		pem, err := os.ReadFile(cfg.caCert)
		if err != nil {
			initErr = fmt.Errorf("nonodb: read TLS CA %s: %w", cfg.caCert, err)
		} else {
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(pem) {
				initErr = fmt.Errorf("nonodb: no certificates in TLS CA %s", cfg.caCert)
			} else {
				tlsConfig.RootCAs = roots
			}
		}
	}
	if cfg.clientCert != "" || cfg.clientKey != "" {
		if cfg.clientCert == "" || cfg.clientKey == "" {
			initErr = errors.New("nonodb: TLS client certificate and key must be set together")
		} else {
			pair, err := tls.LoadX509KeyPair(cfg.clientCert, cfg.clientKey)
			if err != nil {
				initErr = fmt.Errorf("nonodb: load TLS client certificate: %w", err)
			} else {
				tlsConfig.Certificates = []tls.Certificate{pair}
			}
		}
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig}
	baseURL := cfg.baseURL
	if baseURL == "" {
		if cfg.socketPath == "" {
			if runtime.GOOS == "windows" {
				baseURL = "http://127.0.0.1:7878"
			} else {
				cfg.socketPath = "/run/nonodb.sock"
			}
		}
		if cfg.socketPath != "" {
			socketPath := cfg.socketPath
			transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				var dialer net.Dialer
				return dialer.DialContext(ctx, "unix", socketPath)
			}
			baseURL = "http://localhost"
		}
	}

	database := cfg.database
	if database == "" {
		database = "default"
	}
	route := &writeRoute{baseURL: cfg.writeURL}
	if route.baseURL != "" {
		route.http = &http.Client{
			Transport: &http.Transport{TLSClientConfig: tlsConfig},
			Timeout:   cfg.timeout,
		}
	}
	return &Client{
		baseURL:  strings.TrimRight(baseURL, "/"),
		database: database,
		token:    cfg.token,
		http: &http.Client{
			Transport: transport,
			Timeout:   cfg.timeout,
		},
		write:       route,
		autoPrimary: cfg.autoPrimary,
		tlsConfig:   tlsConfig,
		timeout:     cfg.timeout,
		initErr:     initErr,
	}
}

func envBool(name string) bool {
	switch strings.ToLower(os.Getenv(name)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (c *Client) setWriteURL(url string) {
	url = strings.TrimRight(url, "/")
	if url == "" {
		return
	}
	c.write.mu.Lock()
	defer c.write.mu.Unlock()
	if url == c.write.baseURL {
		return
	}
	c.write.baseURL = url
	c.write.http = &http.Client{
		Transport: &http.Transport{TLSClientConfig: c.tlsConfig},
		Timeout:   c.timeout,
	}
}

func (c *Client) writeConfigured() bool {
	c.write.mu.RLock()
	defer c.write.mu.RUnlock()
	return c.write.baseURL != ""
}

func (c *Client) discoverWriteURL(ctx context.Context) string {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/readyz", nil)
	if err != nil {
		return ""
	}
	response, err := c.http.Do(request)
	if err != nil {
		return ""
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return ""
	}
	var body struct {
		WriteURL    string `json:"write_url"`
		Replication struct {
			WriteURL string `json:"write_url"`
		} `json:"replication"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&body); err != nil {
		return ""
	}
	if body.Replication.WriteURL != "" {
		return strings.TrimRight(body.Replication.WriteURL, "/")
	}
	return strings.TrimRight(body.WriteURL, "/")
}

func (c *Client) writeTarget(ctx context.Context) (string, *http.Client) {
	c.write.mu.RLock()
	baseURL, client := c.write.baseURL, c.write.http
	c.write.mu.RUnlock()
	if baseURL == "" && c.autoPrimary {
		if url := c.discoverWriteURL(ctx); url != "" {
			c.setWriteURL(url)
			c.write.mu.RLock()
			baseURL, client = c.write.baseURL, c.write.http
			c.write.mu.RUnlock()
		}
	}
	if baseURL == "" || client == nil {
		return c.baseURL, c.http
	}
	return baseURL, client
}

func envTimeout() time.Duration {
	value := os.Getenv("NONODB_TIMEOUT")
	if value == "" {
		return 10 * time.Second
	}
	seconds, err := strconv.ParseFloat(value, 64)
	if err != nil || seconds <= 0 {
		return 10 * time.Second
	}
	return time.Duration(seconds * float64(time.Second))
}

func envVerify() bool {
	switch strings.ToLower(os.Getenv("NONODB_TLS_VERIFY")) {
	case "0", "false", "no":
		return false
	default:
		return true
	}
}

// Health checks GET /healthz.
func (c *Client) Health(ctx context.Context) bool {
	if c.initErr != nil {
		return false
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/healthz", nil)
	if err != nil {
		return false
	}
	response, err := c.http.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode == http.StatusOK
}

// Capabilities returns the daemon's public versioned capability document.
func (c *Client) Capabilities(ctx context.Context) (map[string]any, error) {
	if c.initErr != nil {
		return nil, c.initErr
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/capabilities", nil)
	if err != nil {
		return nil, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, &APIError{Code: "http_error", Message: response.Status}
	}
	value, err := decodeAny(raw)
	if err != nil {
		return nil, err
	}
	out, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("capabilities: unexpected response type")
	}
	return out, nil
}

func (c *Client) dataPath(path string) string {
	if c.database == "" || c.database == "default" {
		return path
	}
	return "/" + url.PathEscape(c.database) + path
}

// Exec executes an arbitrary /v1/exec payload and returns its result.
func (c *Client) Exec(ctx context.Context, payload map[string]any) (any, error) {
	raw, err := c.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	return decodeAny(raw)
}

func (c *Client) execRaw(ctx context.Context, payload map[string]any) (json.RawMessage, error) {
	if c.initErr != nil {
		return nil, c.initErr
	}
	isWrite := isWriteOp(payload)
	attempts := 1
	if !isWrite {
		attempts = 3
	}
	redirected := false
	var lastError error
	for attempt := 0; attempt < attempts; attempt++ {
		baseURL, client := c.baseURL, c.http
		if isWrite {
			baseURL, client = c.writeTarget(ctx)
		}
		raw, err := c.execOnce(ctx, payload, baseURL, client)
		if err == nil {
			return raw, nil
		}
		var apiError *APIError
		if errors.As(err, &apiError) {
			// A replica rejected the write without applying it. Retry exactly
			// once against the advertised primary; never retry ambiguous
			// transport or 5xx failures, where the write may have committed.
			if isWrite && apiError.Code == "read_only" && apiError.WriteURL != "" && !redirected &&
				(c.autoPrimary || c.writeConfigured()) &&
				strings.TrimRight(apiError.WriteURL, "/") != strings.TrimRight(baseURL, "/") {
				c.setWriteURL(apiError.WriteURL)
				redirected = true
				attempt-- // the redirect is not one of the read retries
				continue
			}
			return nil, err
		}
		if attempt+1 >= attempts {
			return nil, err
		}
		lastError = err
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(10*(attempt+1)) * time.Millisecond):
		}
	}
	return nil, lastError
}

func (c *Client) execOnce(
	ctx context.Context,
	payload map[string]any,
	baseURL string,
	client *http.Client,
) (json.RawMessage, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		baseURL+c.dataPath("/v1/exec"),
		bytes.NewReader(body),
	)
	if err != nil {
		return nil, err
	}
	request.Header.Set("content-type", "application/json")
	if c.token != "" {
		request.Header.Set("authorization", "Bearer "+c.token)
	}
	if c.vaultKey != "" {
		request.Header.Set("x-nonodb-tenant", c.vaultTenant)
		request.Header.Set("x-nonodb-key-id", c.vaultKeyID)
		request.Header.Set("x-nonodb-key", c.vaultKey)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes))
	if err != nil {
		return nil, err
	}

	var envelope struct {
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  *APIError       `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("nonodb: invalid response (HTTP %d): %.200s", response.StatusCode, raw)
	}
	if !envelope.OK || response.StatusCode < 200 || response.StatusCode >= 300 {
		if envelope.Error == nil {
			envelope.Error = &APIError{
				Code:    "http_error",
				Message: http.StatusText(response.StatusCode),
			}
		}
		if envelope.Error.WriteURL == "" {
			envelope.Error.WriteURL = response.Header.Get("Location")
		}
		envelope.Error.StatusCode = response.StatusCode
		return nil, envelope.Error
	}
	return envelope.Result, nil
}

func sqlIsRead(query any) bool {
	text, ok := query.(string)
	if !ok {
		return false
	}
	for {
		text = strings.TrimSpace(text)
		if strings.HasPrefix(text, "--") {
			if newline := strings.IndexByte(text, '\n'); newline >= 0 {
				text = text[newline+1:]
				continue
			}
			return false
		}
		if strings.HasPrefix(text, "/*") {
			if end := strings.Index(text[2:], "*/"); end >= 0 {
				text = text[2+end+2:]
				continue
			}
			return false
		}
		break
	}
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "select", "explain", "show", "values":
		return true
	default:
		return false
	}
}

func aggregateIsWrite(pipeline any) bool {
	switch stages := pipeline.(type) {
	case []any:
		for _, stage := range stages {
			if item, ok := stage.(map[string]any); ok {
				if _, ok := item["$out"]; ok {
					return true
				}
				if _, ok := item["$merge"]; ok {
					return true
				}
			}
		}
	case []map[string]any:
		for _, item := range stages {
			if _, ok := item["$out"]; ok {
				return true
			}
			if _, ok := item["$merge"]; ok {
				return true
			}
		}
	}
	return false
}

func isWriteOp(payload map[string]any) bool {
	if payload["op"] == "sql" {
		return !sqlIsRead(payload["query"])
	}
	if payload["op"] == "aggregate" {
		return aggregateIsWrite(payload["pipeline"])
	}
	if payload["op"] == "batch" {
		switch ops := payload["ops"].(type) {
		case []any:
			for _, item := range ops {
				if operation, ok := item.(map[string]any); ok && isWriteOp(operation) {
					return true
				}
			}
		case []map[string]any:
			for _, operation := range ops {
				if isWriteOp(operation) {
					return true
				}
			}
		}
		return false
	}
	return !isReadOp(payload)
}

func isReadOp(payload map[string]any) bool {
	op, _ := payload["op"].(string)
	switch op {
	case "find", "find_one", "lookup", "watch", "count", "aggregate", "cursor_aggregate", "cursor_find",
		"get_more", "close_cursor", "explain", "list_indexes", "list_collections",
		"list_text_indexes", "list_fuzzy_indexes", "list_vector_indexes",
		"search", "search_all", "fuzzy", "vector_search", "history", "get_version",
		"get_collection_ttl", "get_collection_history", "get_collection_events",
		"list_subscriptions", "sql", "explain_sql", "map_info", "batch":
		return true
	default:
		return false
	}
}

func decodeAny(raw json.RawMessage) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return value, nil
}

func decodeInto(raw json.RawMessage, out any) error {
	return json.Unmarshal(raw, out)
}

// Vault returns a shallow copy bound to vault encryption headers.
// The key is sent only in headers, never in JSON bodies.
func (c *Client) Vault(tenant, keyID, key string) *Client {
	clone := *c
	clone.vaultTenant = tenant
	clone.vaultKeyID = keyID
	clone.vaultKey = key
	return &clone
}

// storageProfiles name the daemon's columnar storage instead of a feature.
// They are accepted for compatibility but never sent as a profile, because new
// collections are columnar and the storage type is not a user choice.
var storageProfiles = map[string]bool{"": true, "standard": true, "columnar": true}

// featureProfile maps a requested profile to the feature profile sent on the
// wire. "standard" and "columnar" mean the daemon's columnar default and are
// dropped; feature profiles pass through.
func featureProfile(profile string) string {
	value := strings.ToLower(strings.TrimSpace(profile))
	if storageProfiles[value] {
		return ""
	}
	if value == "time-series" {
		return "timeseries"
	}
	return value
}

func applyProfile(req map[string]any, profile string) {
	if resolved := featureProfile(profile); resolved != "" {
		req["profile"] = resolved
	}
}

// CreateCollection creates a collection explicitly. New collections are
// columnar: pass "" for the default, or "vault"/"timeseries" for a feature.
// The legacy "standard" and "columnar" values are accepted but send no
// storage profile.
func (c *Client) CreateCollection(ctx context.Context, name, profile string) error {
	return c.CreateCollectionWithTTL(ctx, name, profile, nil)
}

// CreateCollectionWithTTL creates a collection with an optional default TTL.
func (c *Client) CreateCollectionWithTTL(ctx context.Context, name, profile string, ttlSeconds *uint64) error {
	return c.CreateCollectionWithTTLAndPurge(ctx, name, profile, ttlSeconds, nil)
}

// CreateCollectionWithTTLAndPurge also configures history purging on TTL expiry.
func (c *Client) CreateCollectionWithTTLAndPurge(ctx context.Context, name, profile string, ttlSeconds *uint64, purgeHistory *bool) error {
	req := map[string]any{"op": "create_collection", "coll": name}
	applyProfile(req, profile)
	if ttlSeconds != nil {
		req["ttl_seconds"] = *ttlSeconds
	}
	if purgeHistory != nil {
		req["ttl_purge_history"] = *purgeHistory
	}
	_, err := c.execRaw(ctx, req)
	return err
}

// CreateCollectionWithColumnar creates the default (columnar) collection with
// explicit bucket/compression settings. Settings do not select a storage type.
func (c *Client) CreateCollectionWithColumnar(ctx context.Context, name string, settings map[string]any, ttlSeconds *uint64) error {
	req := map[string]any{
		"op": "create_collection", "coll": name, "columnar": settings,
	}
	if ttlSeconds != nil {
		req["ttl_seconds"] = *ttlSeconds
	}
	_, err := c.execRaw(ctx, req)
	return err
}

// GetCollectionColumnar returns columnar settings and bucket statistics.
func (c *Client) GetCollectionColumnar(ctx context.Context, name string) (map[string]any, error) {
	result, err := c.execRaw(ctx, map[string]any{"op": "get_collection_columnar", "coll": name})
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(result, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// SetCollectionColumnar replaces columnar bucket/compression settings.
func (c *Client) SetCollectionColumnar(ctx context.Context, name string, settings map[string]any) error {
	_, err := c.execRaw(ctx, map[string]any{
		"op": "set_collection_columnar", "coll": name, "settings": settings,
	})
	return err
}

// SetCollectionTTL sets or clears (nil) the collection default TTL.
func (c *Client) SetCollectionTTL(ctx context.Context, name string, ttlSeconds *uint64) error {
	return c.SetCollectionTTLWithPurge(ctx, name, ttlSeconds, nil)
}

// SetCollectionTTLWithPurge also controls history purging on TTL expiry.
func (c *Client) SetCollectionTTLWithPurge(ctx context.Context, name string, ttlSeconds *uint64, purgeHistory *bool) error {
	req := map[string]any{"op": "set_collection_ttl", "coll": name}
	if ttlSeconds == nil {
		req["ttl_seconds"] = nil
	} else {
		req["ttl_seconds"] = *ttlSeconds
	}
	if purgeHistory != nil {
		req["purge_history"] = *purgeHistory
	}
	_, err := c.execRaw(ctx, req)
	return err
}

// CollectionTTL returns the collection default TTL, or nil if unset.
func (c *Client) CollectionTTL(ctx context.Context, name string) (*uint64, error) {
	raw, err := c.execRaw(ctx, map[string]any{"op": "get_collection_ttl", "coll": name})
	if err != nil {
		return nil, err
	}
	var result struct {
		TTLSeconds *uint64 `json:"ttl_seconds"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.TTLSeconds, nil
}

// SetCollectionHistory sets per-collection revision history retention.
// Zero disables new history writes.
func (c *Client) SetCollectionHistory(ctx context.Context, name string, maxVersions int) (map[string]any, error) {
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "set_collection_history", "coll": name, "max_versions": maxVersions,
	})
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CollectionHistory returns per-collection revision history retention.
func (c *Client) CollectionHistory(ctx context.Context, name string) (int, error) {
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "get_collection_history", "coll": name,
	})
	if err != nil {
		return 0, err
	}
	var result struct {
		MaxVersions int `json:"max_versions"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return 0, err
	}
	return result.MaxVersions, nil
}

// SetCollectionEvents enables or disables automatic change events for a collection.
func (c *Client) SetCollectionEvents(ctx context.Context, name string, enabled bool, fields []string) (map[string]any, error) {
	if fields == nil {
		fields = []string{}
	}
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "set_collection_events", "coll": name,
		"enabled": enabled, "fields": fields,
	})
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CollectionEvents returns automatic change-event settings for a collection.
func (c *Client) CollectionEvents(ctx context.Context, name string) (map[string]any, error) {
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "get_collection_events", "coll": name,
	})
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CreateSubscription creates or replaces a conditional subscription.
func (c *Client) CreateSubscription(ctx context.Context, coll string, subscription map[string]any) (map[string]any, error) {
	req := make(map[string]any, len(subscription)+2)
	for k, v := range subscription {
		req[k] = v
	}
	req["op"] = "create_subscription"
	req["coll"] = coll
	raw, err := c.execRaw(ctx, req)
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// RenewSubscription renews a persistent subscription lease.
func (c *Client) RenewSubscription(ctx context.Context, coll, name string, leaseSeconds *uint64) (map[string]any, error) {
	req := map[string]any{"op": "renew_subscription", "coll": coll, "name": name}
	if leaseSeconds != nil {
		req["lease_seconds"] = *leaseSeconds
	}
	raw, err := c.execRaw(ctx, req)
	if err != nil {
		return nil, err
	}
	var result struct {
		Subscription map[string]any `json:"subscription"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Subscription, nil
}

// DeleteSubscription removes a conditional subscription.
func (c *Client) DeleteSubscription(ctx context.Context, coll, name string) (bool, error) {
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "delete_subscription", "coll": coll, "name": name,
	})
	if err != nil {
		return false, err
	}
	var result struct {
		Deleted bool `json:"deleted"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return false, err
	}
	return result.Deleted, nil
}

// ListSubscriptions lists conditional subscriptions on a collection.
func (c *Client) ListSubscriptions(ctx context.Context, coll string) ([]map[string]any, error) {
	raw, err := c.execRaw(ctx, map[string]any{"op": "list_subscriptions", "coll": coll})
	if err != nil {
		return nil, err
	}
	var result struct {
		Subscriptions []map[string]any `json:"subscriptions"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Subscriptions, nil
}

// Collections lists collection names.
func (c *Client) Collections(ctx context.Context) ([]string, error) {
	raw, err := c.execRaw(ctx, map[string]any{"op": "list_collections"})
	if err != nil {
		return nil, err
	}
	var result struct {
		Collections []string `json:"collections"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Collections, nil
}

// ListCollections returns collection names plus one metadata entry per
// collection. A sharded entry carries `sharded: true`, `shard_count`,
// `shard_key` and `catalog_version`.
func (c *Client) ListCollections(ctx context.Context) (CollectionsInfo, error) {
	raw, err := c.execRaw(ctx, map[string]any{"op": "list_collections"})
	if err != nil {
		return CollectionsInfo{}, err
	}
	var result struct {
		Collections    []string         `json:"collections"`
		CollectionInfo []CollectionInfo `json:"collection_info"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return CollectionsInfo{}, err
	}
	return CollectionsInfo{Collections: result.Collections, CollectionInfo: result.CollectionInfo}, nil
}

// CollectionInfo returns metadata for one collection, or nil when it is absent.
func (c *Client) CollectionInfo(ctx context.Context, name string) (*CollectionInfo, error) {
	list, err := c.ListCollections(ctx)
	if err != nil {
		return nil, err
	}
	for index := range list.CollectionInfo {
		if list.CollectionInfo[index].Name == name {
			info := list.CollectionInfo[index]
			return &info, nil
		}
	}
	return nil, nil
}

// ShardingCapability asks whether one operation is supported on a sharded
// collection. An unsupported operation returns *APIError with IsUnsupported().
func (c *Client) ShardingCapability(ctx context.Context, coll, operation string) (map[string]any, error) {
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "sharding_capability", "coll": coll, "operation": operation,
	})
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CreateShardedCollection creates a logical sharded collection. The daemon
// routes each _id to one shard, so clients keep writing to one endpoint.
func (c *Client) CreateShardedCollection(ctx context.Context, name string, options ShardedCreateOptions) error {
	shards := options.Shards
	if shards == 0 {
		shards = 10
	}
	shardKey := options.ShardKey
	if shardKey == "" {
		shardKey = "hash"
	}
	profile := options.Profile
	if profile == "" && options.Timeseries != nil {
		profile = "timeseries"
	}
	sharded := map[string]any{"shards": shards, "shard_key": shardKey}
	if options.MapSize > 0 {
		sharded["map_size"] = options.MapSize
	}
	payload := map[string]any{
		"op": "create_collection", "coll": name, "sharded": sharded,
	}
	applyProfile(payload, profile)
	if options.Columnar != nil {
		payload["columnar"] = options.Columnar
	}
	if options.Timeseries != nil {
		payload["timeseries"] = options.Timeseries
	}
	if options.TTLSeconds != nil {
		payload["ttl_seconds"] = *options.TTLSeconds
	}
	_, err := c.execRaw(ctx, payload)
	return err
}

// SQL runs a read-only SQL SELECT and returns its rows.
// Parameters are positional and may use ? or $1 placeholders.
func (c *Client) SQL(ctx context.Context, query string, params ...any) ([]map[string]any, error) {
	if params == nil {
		params = []any{}
	}
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "sql", "query": query, "params": params,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		Results []map[string]any `json:"results"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Results, nil
}

// ExplainSQL returns the plan selected for a read-only SQL SELECT.
func (c *Client) ExplainSQL(ctx context.Context, query string, params ...any) (map[string]any, error) {
	if params == nil {
		params = []any{}
	}
	raw, err := c.execRaw(ctx, map[string]any{
		"op": "explain_sql", "query": query, "params": params,
	})
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// Batch executes read-only operations in one LMDB transaction.
func (c *Client) Batch(ctx context.Context, ops []map[string]any) ([]BatchEntry, error) {
	return c.batchWithOp(ctx, "batch", ops)
}

// WriteBatch executes writes atomically: all operations commit or none do.
func (c *Client) WriteBatch(ctx context.Context, ops []map[string]any) ([]BatchEntry, error) {
	return c.batchWithOp(ctx, "write_batch", ops)
}

func (c *Client) batchWithOp(
	ctx context.Context,
	op string,
	ops []map[string]any,
) ([]BatchEntry, error) {
	raw, err := c.execRaw(ctx, map[string]any{"op": op, "ops": ops})
	if err != nil {
		return nil, err
	}
	var result struct {
		Results []BatchEntry `json:"results"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Results, nil
}

// Collection returns a handle for one collection.
func (c *Client) Collection(name string) *Collection {
	return &Collection{client: c, Name: name}
}

// Collection is a handle for one collection.
type Collection struct {
	client *Client
	Name   string
}

// Insert inserts a document and returns its _id. The id is a string for
// string ids or map[string]any{"$oid": "..."} for ObjectId ids.
func (c *Collection) Insert(ctx context.Context, doc any) (any, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "insert", "coll": c.Name, "doc": doc,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		ID any `json:"inserted_id"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.ID, nil
}

// InsertMany inserts documents and returns their _id values. Each id is a
// string or map[string]any{"$oid": "..."} for ObjectId ids.
func (c *Collection) InsertMany(ctx context.Context, docs []any) ([]any, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "insert_many", "coll": c.Name, "docs": docs,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		IDs []any `json:"inserted_ids"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.IDs, nil
}

// Update updates documents and returns the number modified.
func (c *Collection) Update(
	ctx context.Context,
	filter, update map[string]any,
	options UpdateOptions,
) (int64, error) {
	result, err := c.UpdateResult(ctx, filter, update, options)
	if err != nil {
		return 0, err
	}
	return result.Modified, nil
}

// UpdateResult updates documents and returns match/upsert details.
func (c *Collection) UpdateResult(
	ctx context.Context,
	filter, update map[string]any,
	options UpdateOptions,
) (UpdateResult, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "update", "coll": c.Name, "filter": filter, "update": update,
		"multi": options.Multi, "upsert": options.Upsert,
	})
	if err != nil {
		return UpdateResult{}, err
	}
	var result UpdateResult
	if err := decodeInto(raw, &result); err != nil {
		return UpdateResult{}, err
	}
	return result, nil
}

// Delete deletes documents and returns the number deleted.
func (c *Collection) Delete(ctx context.Context, filter map[string]any, multi bool) (int64, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "delete", "coll": c.Name, "filter": filter, "multi": multi,
	})
	if err != nil {
		return 0, err
	}
	var result struct {
		Deleted int64 `json:"deleted"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return 0, err
	}
	return result.Deleted, nil
}

// WriteBatch atomically writes several operations in this collection.
func (c *Collection) WriteBatch(ctx context.Context, ops []map[string]any) ([]BatchEntry, error) {
	withColl := make([]map[string]any, len(ops))
	for index, op := range ops {
		copyOp := make(map[string]any, len(op)+1)
		for key, value := range op {
			copyOp[key] = value
		}
		if _, ok := copyOp["coll"]; !ok {
			copyOp["coll"] = c.Name
		}
		withColl[index] = copyOp
	}
	return c.client.WriteBatch(ctx, withColl)
}

// CreateIndex creates a single-field or compound index.
func (c *Collection) CreateIndex(
	ctx context.Context,
	fields []string,
	options IndexOptions,
) (bool, error) {
	include := options.Include
	if include == nil {
		include = []string{}
	}
	_, err := c.client.execRaw(ctx, map[string]any{
		"op": "create_index", "coll": c.Name, "fields": fields,
		"unique": options.Unique, "include": include,
	})
	return err == nil, err
}

// CreateFieldIndex creates a single-field index.
func (c *Collection) CreateFieldIndex(
	ctx context.Context,
	field string,
	unique bool,
) (bool, error) {
	return c.CreateIndex(ctx, []string{field}, IndexOptions{Unique: unique})
}

// DropIndex drops an index by its name (`field` or `a+b`).
func (c *Collection) DropIndex(ctx context.Context, name string) (bool, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "drop_index", "coll": c.Name, "field": name,
	})
	if err != nil {
		return false, err
	}
	var result struct {
		Dropped bool `json:"dropped"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return false, err
	}
	return result.Dropped, nil
}

// ListIndexes lists secondary index definitions.
func (c *Collection) ListIndexes(ctx context.Context) ([]map[string]any, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "list_indexes", "coll": c.Name,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		Indexes []map[string]any `json:"indexes"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Indexes, nil
}

// Lookup performs ordered point lookups by _id or a unique index.
// by is one field name or a []string for a compound unique index. For a
// compound lookup each value must be an array with the same number of elements.
// Missing or malformed values produce a nil document. Fields is an inclusive
// projection and can be served from a covering index without reading the
// document. Projection accepts a normal flat projection (including _id: 0) and
// cannot be combined with Fields.
func (c *Collection) Lookup(
	ctx context.Context,
	by any,
	values []any,
	options LookupOptions,
) ([]map[string]any, error) {
	if options.Fields != nil && options.Projection != nil {
		return nil, fmt.Errorf("nonodb: lookup accepts either Fields or Projection, not both")
	}
	payload := map[string]any{
		"op": "lookup", "coll": c.Name, "by": by, "values": values,
	}
	if options.Fields != nil {
		payload["fields"] = options.Fields
	}
	if options.Projection != nil {
		payload["projection"] = options.Projection
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	var result struct {
		Results []map[string]any `json:"results"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Results, nil
}

// LookupChunked runs ordered lookups in bounded requests. The concatenated
// result has the same length and order as values, with nil entries for missing
// keys. chunkSize must be between 1 and 10,000.
func (c *Collection) LookupChunked(
	ctx context.Context,
	by any,
	values []any,
	options LookupOptions,
	chunkSize int,
) ([]map[string]any, error) {
	if chunkSize < 1 || chunkSize > 10000 {
		return nil, fmt.Errorf("nonodb: lookup chunkSize must be between 1 and 10000")
	}
	documents := make([]map[string]any, 0, len(values))
	for start := 0; start < len(values); start += chunkSize {
		end := start + chunkSize
		if end > len(values) {
			end = len(values)
		}
		chunk, err := c.Lookup(ctx, by, values[start:end], options)
		if err != nil {
			return nil, err
		}
		documents = append(documents, chunk...)
	}
	return documents, nil
}

// LookupJoin attaches matching foreign documents to local documents. Keys are
// read from options.LocalField in each local document and looked up in foreign
// with LookupChunked. The result preserves input order and length. Missing
// keys, or keys without a foreign match, receive nil in options.AsField. Input
// documents are copied, not modified.
func (c *Collection) LookupJoin(
	ctx context.Context,
	foreign *Collection,
	docs []map[string]any,
	options LookupJoinOptions,
) ([]map[string]any, error) {
	if foreign == nil {
		return nil, fmt.Errorf("nonodb: lookup join requires a foreign collection")
	}
	if options.LocalField == "" {
		return nil, fmt.Errorf("nonodb: lookup join LocalField must not be empty")
	}
	if options.AsField == "" {
		options.AsField = "joined"
	}
	if options.ChunkSize == 0 {
		options.ChunkSize = 1000
	}
	if options.ForeignBy == nil {
		options.ForeignBy = "_id"
	}
	keys := make([]any, len(docs))
	for index, doc := range docs {
		if doc == nil {
			return nil, fmt.Errorf("nonodb: lookup join documents must be objects")
		}
		keys[index] = doc[options.LocalField]
	}
	matches, err := foreign.LookupChunked(ctx, options.ForeignBy, keys,
		LookupOptions{Fields: options.Fields, Projection: options.Projection},
		options.ChunkSize)
	if err != nil {
		return nil, err
	}
	if len(matches) != len(docs) {
		return nil, fmt.Errorf("nonodb: lookup join returned %d matches for %d documents",
			len(matches), len(docs))
	}
	rows := make([]map[string]any, len(docs))
	for index, doc := range docs {
		row := make(map[string]any, len(doc)+1)
		for key, value := range doc {
			row[key] = value
		}
		if matches[index] == nil {
			row[options.AsField] = nil
		} else {
			row[options.AsField] = matches[index]
		}
		rows[index] = row
	}
	return rows, nil
}

// LookupOne returns one document by _id or a unique index.
// LookupOne returns one document by _id or a unique index.
func (c *Collection) LookupOne(
	ctx context.Context,
	by any,
	value any,
	options LookupOptions,
) (map[string]any, error) {
	results, err := c.Lookup(ctx, by, []any{value}, options)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, nil
	}
	return results[0], nil
}

// GetMany fetches many documents by _id in one lookup request. Pass either
// []string or []any so ObjectId ids can be used alongside string ids.
func (c *Collection) GetMany(ctx context.Context, ids any) ([]map[string]any, error) {
	var values []any
	switch typed := ids.(type) {
	case []string:
		values = make([]any, len(typed))
		for index, id := range typed {
			values[index] = id
		}
	case []any:
		values = typed
	default:
		return nil, fmt.Errorf("nonodb: GetMany accepts []string or []any ids")
	}
	results, err := c.Lookup(ctx, "_id", values, LookupOptions{})
	if err != nil {
		return nil, err
	}
	documents := make([]map[string]any, 0, len(results))
	for _, document := range results {
		if document != nil {
			documents = append(documents, document)
		}
	}
	return documents, nil
}

// History lists document revisions, newest first.
func (c *Collection) History(
	ctx context.Context,
	id any,
	limit int,
	includeDocs bool,
) ([]map[string]any, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "history", "coll": c.Name, "id": id,
		"limit": limit, "include_docs": includeDocs,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		Revisions []map[string]any `json:"revisions"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Revisions, nil
}

// GetVersion reads one exact document revision. It returns nil when the
// revision does not exist.
func (c *Collection) GetVersion(
	ctx context.Context,
	id any,
	version uint64,
) (map[string]any, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "get_version", "coll": c.Name, "id": id, "version": version,
	})
	if err != nil {
		return nil, err
	}
	if string(raw) == "null" {
		return nil, nil
	}
	var result map[string]any
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CreateTextIndex creates a full-text index.
func (c *Collection) CreateTextIndex(ctx context.Context, field string) (bool, error) {
	_, err := c.client.execRaw(ctx, map[string]any{
		"op": "create_text_index", "coll": c.Name, "field": field,
	})
	return err == nil, err
}

// DropTextIndex drops a full-text index.
func (c *Collection) DropTextIndex(ctx context.Context, field string) (bool, error) {
	return c.dropFieldIndex(ctx, "drop_text_index", field)
}

// ListTextIndexes lists full-text index fields.
func (c *Collection) ListTextIndexes(ctx context.Context) ([]string, error) {
	return c.listFieldIndexes(ctx, "list_text_indexes", "text_indexes")
}

// CreateFuzzyIndex creates a fuzzy index.
func (c *Collection) CreateFuzzyIndex(ctx context.Context, field string) (bool, error) {
	_, err := c.client.execRaw(ctx, map[string]any{
		"op": "create_fuzzy_index", "coll": c.Name, "field": field,
	})
	return err == nil, err
}

// DropFuzzyIndex drops a fuzzy index.
func (c *Collection) DropFuzzyIndex(ctx context.Context, field string) (bool, error) {
	return c.dropFieldIndex(ctx, "drop_fuzzy_index", field)
}

// ListFuzzyIndexes lists fuzzy index fields.
func (c *Collection) ListFuzzyIndexes(ctx context.Context) ([]string, error) {
	return c.listFieldIndexes(ctx, "list_fuzzy_indexes", "fuzzy_indexes")
}

func (c *Collection) dropFieldIndex(
	ctx context.Context,
	op, field string,
) (bool, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": op, "coll": c.Name, "field": field,
	})
	if err != nil {
		return false, err
	}
	var result struct {
		Dropped bool `json:"dropped"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return false, err
	}
	return result.Dropped, nil
}

func (c *Collection) listFieldIndexes(
	ctx context.Context,
	op, key string,
) ([]string, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{"op": op, "coll": c.Name})
	if err != nil {
		return nil, err
	}
	var result map[string][]string
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result[key], nil
}

// CreateVectorIndex creates an exact vector index.
func (c *Collection) CreateVectorIndex(
	ctx context.Context,
	field string,
	dims int,
	metric string,
) (bool, error) {
	payload := map[string]any{
		"op": "create_vector_index", "coll": c.Name, "field": field, "dims": dims,
	}
	if metric != "" {
		payload["metric"] = metric
	}
	_, err := c.client.execRaw(ctx, payload)
	return err == nil, err
}

// DropVectorIndex drops a vector index.
func (c *Collection) DropVectorIndex(ctx context.Context, field string) (bool, error) {
	return c.dropFieldIndex(ctx, "drop_vector_index", field)
}

// ListVectorIndexes lists vector index definitions.
func (c *Collection) ListVectorIndexes(ctx context.Context) ([]VectorIndex, error) {
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "list_vector_indexes", "coll": c.Name,
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		Indexes []VectorIndex `json:"vector_indexes"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Indexes, nil
}

// VectorSearch runs top-K vector search, exact or with the optional IVF sidecar.
func (c *Collection) VectorSearch(
	ctx context.Context,
	field string,
	vector []float32,
	options VectorOptions,
) ([]map[string]any, error) {
	if options.Limit == 0 {
		options.Limit = 10
	}
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "vector_search", "coll": c.Name, "field": field, "vector": vector,
		"filter": nonNilMap(options.Filter), "skip": options.Skip, "limit": options.Limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeResults(raw)
}

// SearchAll runs unified lexical/fuzzy/vector/hybrid search.
// Hybrid results use reciprocal-rank fusion and include _score and _sources.
func (c *Collection) SearchAll(
	ctx context.Context,
	options SearchAllOptions,
) ([]map[string]any, error) {
	if options.Mode == "" {
		options.Mode = "lexical"
	}
	if options.Limit == 0 {
		options.Limit = 10
	}
	payload := map[string]any{
		"op": "search_all", "coll": c.Name, "mode": options.Mode,
		"filter": nonNilMap(options.Filter), "skip": options.Skip, "limit": options.Limit,
	}
	if options.Query != "" {
		payload["query"] = options.Query
	}
	if len(options.Fields) > 0 {
		payload["fields"] = options.Fields
	}
	if options.Vector != nil {
		payload["vector"] = options.Vector
	}
	if options.VectorField != "" {
		payload["vector_field"] = options.VectorField
	}
	if options.MaxDistance > 0 {
		payload["max_distance"] = options.MaxDistance
	}
	if options.RRFK > 0 {
		payload["rrf_k"] = options.RRFK
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	return decodeResults(raw)
}

// Search runs BM25 full-text search.
func (c *Collection) Search(
	ctx context.Context,
	field, query string,
	options SearchOptions,
) ([]map[string]any, error) {
	if options.Limit == 0 {
		options.Limit = 10
	}
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "search", "coll": c.Name, "field": field, "query": query,
		"filter": nonNilMap(options.Filter), "skip": options.Skip, "limit": options.Limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeResults(raw)
}

// Fuzzy runs fuzzy search.
func (c *Collection) Fuzzy(
	ctx context.Context,
	field, query string,
	options FuzzyOptions,
) ([]map[string]any, error) {
	if options.MaxDistance == 0 {
		options.MaxDistance = 2
	}
	if options.Limit == 0 {
		options.Limit = 10
	}
	raw, err := c.client.execRaw(ctx, map[string]any{
		"op": "fuzzy", "coll": c.Name, "field": field, "query": query,
		"max_distance": options.MaxDistance, "filter": nonNilMap(options.Filter),
		"limit": options.Limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeResults(raw)
}

// Watch fetches one long-poll batch from an append-only event collection.
func (c *Collection) Watch(ctx context.Context, options WatchOptions) (WatchBatch, error) {
	limit := options.Limit
	if limit <= 0 {
		limit = 100
	}
	timeout := options.TimeoutMs
	if timeout <= 0 {
		timeout = 1000
	}
	payload := map[string]any{
		"op": "watch", "coll": c.Name,
		"limit": limit, "timeout_ms": timeout,
	}
	if options.After != "" {
		payload["after"] = options.After
	}
	if len(options.Types) > 0 {
		payload["types"] = options.Types
	}
	if options.Filter != nil {
		payload["filter"] = options.Filter
	}
	if options.Projection != nil {
		payload["projection"] = options.Projection
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return WatchBatch{}, err
	}
	var batch WatchBatch
	if err := decodeInto(raw, &batch); err != nil {
		return WatchBatch{}, err
	}
	return batch, nil
}

// Find runs a find query.
func (c *Collection) Find(ctx context.Context, query FindQuery) ([]map[string]any, error) {
	payload := map[string]any{
		"op": "find", "coll": c.Name,
		"filter": nonNilMap(query.Filter), "skip": query.Skip,
	}
	if query.Projection != nil {
		payload["projection"] = query.Projection
	}
	if len(query.Sort) > 0 {
		sort := make([][2]any, len(query.Sort))
		for index, field := range query.Sort {
			sort[index] = [2]any{field.Field, field.Direction}
		}
		payload["sort"] = sort
	}
	if query.Limit != nil {
		payload["limit"] = *query.Limit
	}
	if query.Comment != nil {
		payload["comment"] = *query.Comment
	}
	if query.MaxTimeMS != nil {
		payload["max_time_ms"] = *query.MaxTimeMS
	}
	if query.Hint != nil {
		payload["hint"] = query.Hint
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	return decodeDocuments(raw)
}

// FindOne returns one document or nil.
func (c *Collection) FindOne(
	ctx context.Context,
	filter, projection map[string]any,
) (map[string]any, error) {
	return c.FindOneWithOptions(ctx, filter, FindOneOptions{Projection: projection})
}

// FindOneWithOptions returns one document or nil with query options.
func (c *Collection) FindOneWithOptions(
	ctx context.Context,
	filter map[string]any,
	options FindOneOptions,
) (map[string]any, error) {
	payload := map[string]any{
		"op": "find_one", "coll": c.Name, "filter": nonNilMap(filter),
	}
	if options.Projection != nil {
		payload["projection"] = options.Projection
	}
	if options.Comment != nil {
		payload["comment"] = *options.Comment
	}
	if options.MaxTimeMS != nil {
		payload["max_time_ms"] = *options.MaxTimeMS
	}
	if options.Hint != nil {
		payload["hint"] = options.Hint
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var document map[string]any
	if err := decodeInto(raw, &document); err != nil {
		return nil, err
	}
	return document, nil
}

// Count counts documents matching a filter.
func (c *Collection) Count(ctx context.Context, filter map[string]any) (int64, error) {
	return c.CountWithOptions(ctx, filter, QueryOptions{})
}

// CountWithOptions counts documents with server-side query options.
func (c *Collection) CountWithOptions(
	ctx context.Context,
	filter map[string]any,
	options QueryOptions,
) (int64, error) {
	payload := map[string]any{
		"op": "count", "coll": c.Name, "filter": nonNilMap(filter),
	}
	if options.Comment != nil {
		payload["comment"] = *options.Comment
	}
	if options.MaxTimeMS != nil {
		payload["max_time_ms"] = *options.MaxTimeMS
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return 0, err
	}
	var result struct {
		Count int64 `json:"count"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return 0, err
	}
	return result.Count, nil
}

// Aggregate runs an aggregation pipeline.
func (c *Collection) Aggregate(ctx context.Context, pipeline []any) ([]map[string]any, error) {
	return c.AggregateWithOptions(ctx, pipeline, QueryOptions{})
}

// AggregateWithOptions runs an aggregation pipeline with query options.
// A terminal `$out`/`$merge` stage performs a write and returns an empty slice.
func (c *Collection) AggregateWithOptions(
	ctx context.Context,
	pipeline []any,
	options QueryOptions,
) ([]map[string]any, error) {
	payload := map[string]any{
		"op": "aggregate", "coll": c.Name, "pipeline": pipeline,
	}
	if options.Comment != nil {
		payload["comment"] = *options.Comment
	}
	if options.MaxTimeMS != nil {
		payload["max_time_ms"] = *options.MaxTimeMS
	}
	if options.Durability != nil {
		payload["durability"] = *options.Durability
	}
	raw, err := c.client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	var result struct {
		Results []map[string]any `json:"results"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Results, nil
}

// FindCursor opens a keyset cursor. Sort must be empty or a single _id field.
func (c *Collection) FindCursor(
	ctx context.Context,
	query FindQuery,
	options CursorOptions,
) (*Cursor, error) {
	payload := map[string]any{
		"op": "cursor_find", "coll": c.Name,
		"filter": nonNilMap(query.Filter), "skip": query.Skip,
	}
	if query.Projection != nil {
		payload["projection"] = query.Projection
	}
	if len(query.Sort) > 0 {
		sort := make([][2]any, len(query.Sort))
		for index, field := range query.Sort {
			sort[index] = [2]any{field.Field, field.Direction}
		}
		payload["sort"] = sort
	}
	if query.Limit != nil {
		payload["limit"] = *query.Limit
	}
	if query.Comment != nil {
		payload["comment"] = *query.Comment
	}
	if query.MaxTimeMS != nil {
		payload["max_time_ms"] = *query.MaxTimeMS
	}
	if query.Hint != nil {
		payload["hint"] = query.Hint
	}
	if options.BatchSize > 0 {
		payload["batch_size"] = options.BatchSize
	}
	return openCursor(ctx, c.client, payload, options.BatchSize)
}

// AggregateCursor opens a cursor over an optional leading $match and
// document-local stages.
func (c *Collection) AggregateCursor(
	ctx context.Context,
	pipeline []any,
	options CursorOptions,
) (*Cursor, error) {
	payload := map[string]any{
		"op": "cursor_aggregate", "coll": c.Name, "pipeline": pipeline,
	}
	if options.Limit != nil {
		payload["limit"] = *options.Limit
	}
	if options.BatchSize > 0 {
		payload["batch_size"] = options.BatchSize
	}
	if options.Comment != nil {
		payload["comment"] = *options.Comment
	}
	if options.MaxTimeMS != nil {
		payload["max_time_ms"] = *options.MaxTimeMS
	}
	return openCursor(ctx, c.client, payload, options.BatchSize)
}

func openCursor(ctx context.Context, client *Client, payload map[string]any, batchSize int64) (*Cursor, error) {
	raw, err := client.execRaw(ctx, payload)
	if err != nil {
		return nil, err
	}
	page, err := decodeCursorPage(raw)
	if err != nil {
		return nil, err
	}
	return &Cursor{
		client:      client,
		cursorID:    page.cursorID,
		resumeToken: page.resumeToken,
		batchSize:   batchSize,
		docs:        page.docs,
		hasMore:     page.hasMore,
	}, nil
}

func decodeDocuments(raw json.RawMessage) ([]map[string]any, error) {
	var documents []map[string]any
	if err := decodeInto(raw, &documents); err != nil {
		return nil, err
	}
	return documents, nil
}

func decodeResults(raw json.RawMessage) ([]map[string]any, error) {
	var result struct {
		Results []map[string]any `json:"results"`
	}
	if err := decodeInto(raw, &result); err != nil {
		return nil, err
	}
	return result.Results, nil
}

func nonNilMap(value map[string]any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	return value
}
