package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type unavailableDriver struct{}

func (unavailableDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("test: database unavailable")
}

func init() {
	sql.Register("policy-unavailable", unavailableDriver{})
}

func TestMain(m *testing.M) {
	xlog = newLogger("stderr")
	os.Exit(m.Run())
}

func TestFormatPolicyResponse(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"DUNNO", "action=DUNNO\n\n"},
		{"REJECT bad sender", "action=REJECT text=bad sender\n\n"},
		{"DEFER quota exceeded", "action=DEFER text=quota exceeded\n\n"},
	}
	for _, tc := range tests {
		if got := formatPolicyResponse(tc.in); got != tc.want {
			t.Errorf("formatPolicyResponse(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestQfix(t *testing.T) {
	old := xdbtype
	t.Cleanup(func() { xdbtype = old })

	xdbtype = DB_MYSQL
	if got, want := qfix("a=$1 and b=$12"), "a=? and b=?"; got != want {
		t.Errorf("mysql qfix = %q, want %q", got, want)
	}
	xdbtype = DB_POSTGRES
	if got, want := qfix("a=$1 and b=$12"), "a=$1 and b=$12"; got != want {
		t.Errorf("postgres qfix = %q, want %q", got, want)
	}
}

func TestInsertPolicyQuery(t *testing.T) {
	old := xdbtype
	t.Cleanup(func() { xdbtype = old })

	xdbtype = DB_MYSQL
	if got := insertPolicyQuery("relay_policy"); !strings.Contains(got, "ON DUPLICATE KEY UPDATE") {
		t.Errorf("mysql insert = %q, want ON DUPLICATE KEY UPDATE", got)
	}
	xdbtype = DB_POSTGRES
	if got := insertPolicyQuery("relay_policy"); !strings.Contains(got, "ON CONFLICT (type, item) DO NOTHING") {
		t.Errorf("postgres insert = %q, want ON CONFLICT DO NOTHING", got)
	}
}

func TestNextQuota(t *testing.T) {
	tests := []struct {
		name       string
		quota, max float64
		deltaT     int64
		want       float64
	}{
		{"fresh entry counts once", 0, 500, 0, 1},
		{"consecutive message increments", 1, 500, 0, 2},
		{"partial refill", 100, 3600, 10, 91},
		{"full refill still counts the message", 1, 500, 3600, 1},
		{"over quota", 500, 500, 0, 501},
		{"negative delta grants refill", 5, 500, -3600, 506},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := nextQuota(tc.quota, tc.max, tc.deltaT); got != tc.want {
				t.Errorf("nextQuota(%v, %v, %d) = %v, want %v", tc.quota, tc.max, tc.deltaT, got, tc.want)
			}
		})
	}
}

func TestMakeConnstringMySQL(t *testing.T) {
	oldCfg, oldType := cfg, xdbtype
	t.Cleanup(func() { cfg, xdbtype = oldCfg, oldType })
	cfg = map[string]string{
		"dbuser": "polka",
		"dbpass": "p@ss:w/rd",
		"dbhost": "127.0.0.1",
		"dbport": "3306",
		"dbname": "my db",
	}
	xdbtype = DB_MYSQL

	parsed, err := mysql.ParseDSN(make_connstring(xdbtype))
	if err != nil {
		t.Fatalf("generated DSN does not parse: %v", err)
	}
	if parsed.User != "polka" || parsed.Passwd != "p@ss:w/rd" {
		t.Errorf("credentials = %q/%q, want polka/p@ss:w/rd", parsed.User, parsed.Passwd)
	}
	if parsed.Addr != "127.0.0.1:3306" || parsed.DBName != "my db" {
		t.Errorf("addr/dbname = %q/%q, want 127.0.0.1:3306/my db", parsed.Addr, parsed.DBName)
	}
	if parsed.Params["autocommit"] != "true" {
		t.Errorf("autocommit param = %q, want true", parsed.Params["autocommit"])
	}
}

func TestMakeConnstringPostgres(t *testing.T) {
	oldCfg, oldType := cfg, xdbtype
	t.Cleanup(func() { cfg, xdbtype = oldCfg, oldType })
	cfg = map[string]string{
		"dbuser": "polka",
		"dbpass": "p@ss:w/rd",
		"dbhost": "127.0.0.1",
		"dbport": "5432",
		"dbname": "policy",
	}
	xdbtype = DB_POSTGRES

	u, err := url.Parse(make_connstring(xdbtype))
	if err != nil {
		t.Fatalf("generated DSN does not parse: %v", err)
	}
	password, _ := u.User.Password()
	if u.User.Username() != "polka" || password != "p@ss:w/rd" {
		t.Errorf("credentials = %q/%q, want polka/p@ss:w/rd", u.User.Username(), password)
	}
	if u.Host != "127.0.0.1:5432" || u.Path != "/policy" {
		t.Errorf("host/path = %q/%q, want 127.0.0.1:5432 and /policy", u.Host, u.Path)
	}
	if u.Query().Get("sslmode") != "disable" {
		t.Errorf("sslmode = %q, want disable", u.Query().Get("sslmode"))
	}
}

func TestUnixTstamp(t *testing.T) {
	old := xdbtype
	t.Cleanup(func() { xdbtype = old })

	xdbtype = DB_MYSQL
	if got, want := unix_tstamp("ts"), "unix_timestamp(ts)"; got != want {
		t.Errorf("mysql unix_tstamp = %q, want %q", got, want)
	}
	xdbtype = DB_POSTGRES
	if got, want := unix_tstamp("ts"), "extract(epoch from ts)::bigint"; got != want {
		t.Errorf("postgres unix_tstamp = %q, want %q", got, want)
	}
}

func TestSetDBType(t *testing.T) {
	tests := map[string]int{"mysql": DB_MYSQL, "postgres": DB_POSTGRES, "oracle": DB_OTHER}
	for in, want := range tests {
		if got := set_dbtype(in); got != want {
			t.Errorf("set_dbtype(%q) = %d, want %d", in, got, want)
		}
	}
}

func newUnavailableDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("policy-unavailable", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// exchange runs one policy request against handleRequest with a database that
// cannot be reached, so every request exercises the DUNNO path.
func exchange(t *testing.T, payload string) string {
	t.Helper()
	return exchangeWithDB(t, newUnavailableDB(t), payload)
}

func exchangeWithDB(t *testing.T, db *sql.DB, payload string) string {
	t.Helper()
	client, server := net.Pipe()

	done := make(chan struct{})
	go func() {
		handleRequest(server, db)
		close(done)
	}()
	go func() {
		_, _ = client.Write([]byte(payload))
	}()

	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	data, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("reading response: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleRequest did not return")
	}
	_ = client.Close()
	return string(data)
}

func TestHandleRequestReturnsDUNNOWhenDBUnavailable(t *testing.T) {
	got := exchange(t, "sasl_username=bob\nclient_address=10.0.0.1\nsender=a@b.c\nrecipient=d@e.f\n\n")
	if want := "action=DUNNO\n\n"; got != want {
		t.Fatalf("response = %q, want %q", got, want)
	}
}

func TestHandleRequestRejectsOversizedLine(t *testing.T) {
	got := exchange(t, strings.Repeat("x", requestMaxLine+1024)+"\n\n")
	if got != "" {
		t.Fatalf("expected no response for oversized request, got %q", got)
	}
}

func TestFixSessionSkipsUnknownBackend(t *testing.T) {
	old := xdbtype
	t.Cleanup(func() { xdbtype = old })
	xdbtype = DB_OTHER

	if err := fixSession(context.Background(), nil); err != nil {
		t.Fatalf("fixSession(%d) = %v, want nil", DB_OTHER, err)
	}
}

func TestBuildCommitUsesInjectedValue(t *testing.T) {
	old := commit
	t.Cleanup(func() { commit = old })
	commit = "deadbeef"
	if got := buildCommit(); got != "deadbeef" {
		t.Errorf("buildCommit() = %q, want deadbeef", got)
	}
}

func TestNewLoggerStderr(t *testing.T) {
	for _, mode := range []string{"stderr", "console"} {
		l := newLogger(mode)
		if l.mode != LOG_STDERR {
			t.Errorf("newLogger(%q).mode = %d, want LOG_STDERR", mode, l.mode)
		}
	}
}
