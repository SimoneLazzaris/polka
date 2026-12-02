package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeStore emulates the two tables polka touches. It is enough of a
// database/sql driver to exercise policy_verify through handleRequest.
type fakeRow struct {
	max   *float64
	quota *float64
	ts    time.Time
}

type fakeStore struct {
	mu            sync.Mutex
	rows          map[string]*fakeRow
	badSenders    []string
	badRecipients []string
	clock         time.Time
	frozen        bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{rows: make(map[string]*fakeRow)}
}

func (s *fakeStore) now() time.Time {
	if s.frozen {
		return s.clock
	}
	return time.Now()
}

func (s *fakeStore) advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clock = s.clock.Add(d)
}

func (s *fakeStore) quota(typ, item string) (float64, float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[policyKey(typ, item)]
	if !ok || row.max == nil || row.quota == nil {
		return 0, 0, false
	}
	return *row.max, *row.quota, true
}

func (s *fakeStore) blockSender(pattern string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.badSenders = append(s.badSenders, pattern)
}

func (s *fakeStore) blockRecipient(pattern string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.badRecipients = append(s.badRecipients, pattern)
}

// likeMatch implements the SQL LIKE semantics the blacklist relies on:
// '%' matches any run of characters, '_' matches one, case-insensitively.
func likeMatch(pattern, value string) bool {
	var b strings.Builder
	b.WriteString("(?is)^")
	for _, r := range pattern {
		switch r {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	return regexp.MustCompile(b.String()).MatchString(value)
}

func policyKey(typ, item string) string { return typ + "\x00" + item }

type fakeConnector struct{ store *fakeStore }

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeConn{store: c.store}, nil
}

func (c *fakeConnector) Driver() driver.Driver { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, fmt.Errorf("fake driver must be used through a connector")
}

type fakeTx struct{}

func (fakeTx) Commit() error   { return nil }
func (fakeTx) Rollback() error { return nil }

type fakeConn struct {
	store *fakeStore
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("fake: prepared statements not supported")
}
func (c *fakeConn) Close() error              { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) { return fakeTx{}, nil }
func (c *fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return fakeTx{}, nil
}

func namedString(v driver.NamedValue) string {
	switch value := v.Value.(type) {
	case string:
		return value
	case []byte:
		return string(value)
	default:
		return fmt.Sprint(value)
	}
}

func namedFloat(v driver.NamedValue) (float64, error) {
	switch value := v.Value.(type) {
	case float64:
		return value, nil
	case int64:
		return float64(value), nil
	case string:
		return strconv.ParseFloat(value, 64)
	case []byte:
		return strconv.ParseFloat(string(value), 64)
	default:
		return 0, fmt.Errorf("fake: cannot convert %T to float64", v.Value)
	}
}

func (c *fakeConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	s := c.store
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case strings.HasPrefix(q, "set "):
		return driver.RowsAffected(0), nil

	case strings.HasPrefix(q, "insert into"):
		amount, err := namedFloat(args[2])
		if err != nil {
			return nil, err
		}
		key := policyKey(namedString(args[0]), namedString(args[1]))
		if _, exists := s.rows[key]; exists {
			return driver.RowsAffected(0), nil
		}
		zero := 0.0
		s.rows[key] = &fakeRow{max: &amount, quota: &zero, ts: s.now()}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(q, "update"):
		amount, err := namedFloat(args[0])
		if err != nil {
			return nil, err
		}
		key := policyKey(namedString(args[1]), namedString(args[2]))
		row, ok := s.rows[key]
		if !ok {
			return driver.RowsAffected(0), nil
		}
		row.quota = &amount
		row.ts = s.now()
		return driver.RowsAffected(1), nil
	}
	return nil, fmt.Errorf("fake: unsupported exec %q", query)
}

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	s := c.store
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case strings.HasPrefix(q, "select count("):
		patterns := s.badRecipients
		if strings.Contains(q, "from badmailfrom") {
			patterns = s.badSenders
		}
		var count int64
		for _, pattern := range patterns {
			if likeMatch(pattern, namedString(args[0])) {
				count++
			}
		}
		return &fakeRows{count: &count}, nil

	case strings.HasPrefix(q, "select max, quota"):
		row, ok := s.rows[policyKey(namedString(args[0]), namedString(args[1]))]
		rows := &fakeRows{empty: !ok, now: s.now()}
		if ok {
			rows.max = row.max
			rows.quota = row.quota
			rows.ts = row.ts
		}
		return rows, nil
	}
	return nil, fmt.Errorf("fake: unsupported query %q", query)
}

type fakeRows struct {
	max, quota *float64
	ts, now    time.Time
	count      *int64
	empty      bool
	done       bool
}

func (r *fakeRows) Columns() []string {
	if r.count != nil {
		return []string{"count"}
	}
	return []string{"max", "quota", "ts", "now"}
}

func (r *fakeRows) Close() error { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.empty || r.done {
		return io.EOF
	}
	r.done = true

	if r.count != nil {
		dest[0] = *r.count
		return nil
	}
	if r.max != nil {
		dest[0] = int64(*r.max)
	}
	if r.quota != nil {
		dest[1] = *r.quota
	}
	dest[2] = r.ts.Unix()
	dest[3] = r.now.Unix()
	return nil
}

func newFakeDB(t *testing.T) (*fakeStore, *sql.DB) {
	t.Helper()
	store := newFakeStore()
	store.frozen = true
	store.clock = time.Unix(1_700_000_000, 0)
	db := sql.OpenDB(&fakeConnector{store: store})
	t.Cleanup(func() { db.Close() })
	return store, db
}

func withPolicyCfg(t *testing.T, defaultQuota string) {
	t.Helper()
	oldCfg, oldType := cfg, xdbtype
	t.Cleanup(func() { cfg, xdbtype = oldCfg, oldType })
	cfg = map[string]string{
		"defaultquota":      defaultQuota,
		"sender_accounting": "0",
		"policy_table":      "relay_policy",
		"badmailfrom_table": "badmailfrom",
		"badmailto_table":   "badmailto",
	}
	xdbtype = DB_MYSQL
}

// TestPostfixBurstSaturatesQuota sends ten messages per second as the only
// user on the system and checks that the quota fills up and then recovers.
func TestPostfixBurstSaturatesQuota(t *testing.T) {
	store, db := newFakeDB(t)
	// Quota overrides max, and max is both the cap and the hourly refill
	// rate: ten messages of credit, refilled at ten messages per hour.
	withPolicyCfg(t, "10")

	const interval = 100 * time.Millisecond
	const requests = 20
	var accepted, deferred int
	for i := 0; i < requests; i++ {
		resp := exchangeWithDB(t, db, "sasl_username=burst\nclient_address=10.0.0.1\n\n")
		switch resp {
		case "action=DUNNO\n\n":
			accepted++
		case "action=DEFER text=quota exceeded\n\n":
			deferred++
		default:
			t.Fatalf("request %d: unexpected response %q", i, resp)
		}
		store.advance(interval)
	}

	if accepted != 10 {
		t.Errorf("accepted %d messages, want 10 before saturation", accepted)
	}
	if deferred != requests-accepted {
		t.Errorf("deferred %d messages, want %d", deferred, requests-accepted)
	}
	max, quota, ok := store.quota("U", "burst")
	if !ok {
		t.Fatal("no policy row for U:burst")
	}
	if max != 10 {
		t.Errorf("max = %v, want 10", max)
	}
	if quota < 9.8 || quota > 10 {
		t.Errorf("stored quota = %v, want about 9.9", quota)
	}

	// Ten messages per hour means six minutes of silence buys one message.
	store.advance(361 * time.Second)
	if resp := exchangeWithDB(t, db, "sasl_username=burst\nclient_address=10.0.0.1\n\n"); resp != "action=DUNNO\n\n" {
		t.Errorf("after refill: response %q, want action=DUNNO", resp)
	}
	if resp := exchangeWithDB(t, db, "sasl_username=burst\nclient_address=10.0.0.1\n\n"); resp != "action=DEFER text=quota exceeded\n\n" {
		t.Errorf("after second burst message: response %q, want DEFER", resp)
	}
}
