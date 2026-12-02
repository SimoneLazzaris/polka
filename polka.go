package main

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"

	//	"log"
	"flag"
	"sync"

	"github.com/coreos/go-systemd/v22/daemon"
)

type connData struct {
	sasl_user  string
	ip_address string
	sender     string
	rcpt       string
}

// commit is set at build time with:
// go build -ldflags "-X main.commit=$(git rev-parse --short=8 HEAD)"
var commit = "unknown"

const (
	requestReadTimeout  = 30 * time.Second
	requestWriteTimeout = 10 * time.Second
	requestMaxLine      = 64 * 1024
	maxConcurrentReqs   = 128
)

// failOpen controls what a blacklist check does when the database errors.
// A database outage must not silently block mail, so errors accept the
// message; set this to false to reject instead.
const failOpen = true

var (
	xdbtype int
	xlog    *logger
	xdebug  *bool
	xconfig *string
	xmutex  sync.Mutex
)

func init() {
	xdebug = flag.Bool("debug", false, "enable debugging")
	xconfig = flag.String("config", defaultCfgfile, "path to configuration file")
}

func main() {
	fmt.Printf("POLKA starting, commit %s\n", buildCommit())
	flag.Parse()
	InitCfg(*xconfig)
	if err := validateConfig(); err != nil {
		fmt.Fprintln(os.Stderr, "Configuration error:", err)
		os.Exit(1)
	}
	InitReputation()
	if *xdebug {
		fmt.Println("Starting in debug mode")
	}
	xlog = newLogger(cfg["logtype"])
	daemon.SdNotify(false, "READY=1")
	// Listen for incoming connections.
	l, err := net.Listen("tcp", cfg["bind"]+":"+cfg["port"])
	if err != nil {
		fmt.Println("Error listening:", err.Error())
		os.Exit(1)
	}
	defer l.Close()

	// open connection to the database
	dbtype := ""
	if dbt, ok := cfg["dbtype"]; ok {
		dbtype = dbt
	} else {
		dbtype = "mysql"
	}
	xdbtype = set_dbtype(dbtype)

	connstring := make_connstring(xdbtype)
	if *xdebug {
		xlog.Infof("connecting to %s", connstring)
	}
	db, err := sql.Open(dbtype, connstring)
	if err != nil {
		xlog.Errorf("Error connecting to the database: %s", err.Error())
		os.Exit(99)
	}
	defer db.Close()
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(5 * time.Minute)
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := db.PingContext(pingCtx); err != nil {
		xlog.Errorf("Database unreachable at startup: %s", err.Error())
	}
	cancelPing()

	slots := make(chan struct{}, maxConcurrentReqs)
	var acceptBackoff time.Duration
	for {
		// Listen for an incoming connection.
		conn, err := l.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				if acceptBackoff == 0 {
					acceptBackoff = 5 * time.Millisecond
				} else if acceptBackoff *= 2; acceptBackoff > time.Second {
					acceptBackoff = time.Second
				}
				xlog.Errorf("Error accepting connection: %s; retrying in %s", err.Error(), acceptBackoff)
				time.Sleep(acceptBackoff)
				continue
			}
			xlog.Errorf("Error accepting: %s", err.Error())
			os.Exit(1)
		}
		acceptBackoff = 0
		// Handle connections in a new goroutine.
		slots <- struct{}{}
		go func() {
			defer func() { <-slots }()
			handleRequest(conn, db)
		}()
	}
}

// buildCommit returns the commit injected with -ldflags, falling back to the
// VCS revision recorded by the Go toolchain for local builds.
func buildCommit() string {
	if commit != "unknown" {
		return commit
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" && len(setting.Value) >= 8 {
				return setting.Value[:8]
			}
		}
	}
	return commit
}

func make_connstring(dbtype int) string {
	switch dbtype {
	case DB_MYSQL:
		c := mysql.NewConfig()
		c.User = cfg["dbuser"]
		c.Passwd = cfg["dbpass"]
		c.Net = "tcp"
		c.Addr = net.JoinHostPort(cfg["dbhost"], cfg["dbport"])
		c.DBName = cfg["dbname"]
		c.Timeout = 5 * time.Second
		c.ReadTimeout = 5 * time.Second
		c.WriteTimeout = 5 * time.Second
		c.Params = map[string]string{"autocommit": "true"}
		return c.FormatDSN()
	case DB_POSTGRES:
		q := url.Values{}
		q.Set("sslmode", "disable")
		q.Set("connect_timeout", "5")
		u := url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(cfg["dbuser"], cfg["dbpass"]),
			Host:     net.JoinHostPort(cfg["dbhost"], cfg["dbport"]),
			Path:     "/" + cfg["dbname"],
			RawQuery: q.Encode(),
		}
		return u.String()
	}
	panic("Unknown database")
}

func set_dbtype(db string) int {
	switch db {
	case "mysql":
		return DB_MYSQL
	case "postgres":
		return DB_POSTGRES
	default:
		return DB_OTHER
	}
}

var placeholderRe = regexp.MustCompile(`\$\d+`)

func qfix(q string) string {
	if xdbtype == DB_MYSQL {
		return placeholderRe.ReplaceAllString(q, "?")
	}
	return q
}

// fixSession applies per-connection settings. It must run on the same
// *sql.Conn that the following transaction uses, because database/sql pools
// connections and session state is not guaranteed to persist across calls.
func fixSession(ctx context.Context, dbc *sql.Conn) error {
	switch xdbtype {
	case DB_MYSQL:
		if _, err := dbc.ExecContext(ctx, "set time_zone='+00:00'"); err != nil { // timezone UTC
			return err
		}
		if _, err := dbc.ExecContext(ctx, "set session TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
			return err
		}
	case DB_POSTGRES:
		// Naive timestamp columns are read as UTC by extract(epoch ...), so
		// the session must write now() as UTC too, regardless of host TZ.
		if _, err := dbc.ExecContext(ctx, "SET TIME ZONE 'UTC'"); err != nil {
			return err
		}
	}
	return nil
}

func unix_tstamp(source string) string {
	switch xdbtype {
	case DB_MYSQL:
		return fmt.Sprintf("unix_timestamp(%s)", source)
	case DB_POSTGRES:
		return fmt.Sprintf("extract(epoch from %s)::bigint", source)
	}
	panic("Unknown database")

}

// insertPolicyQuery creates the policy row if it does not exist yet. Running
// this before SELECT ... FOR UPDATE closes the race where two concurrent
// first messages both find no row and both try to INSERT.
func insertPolicyQuery(table string) string {
	const cols = " (type, item, max, quota, ts) values ($1, $2, $3, 0, now())"
	switch xdbtype {
	case DB_MYSQL:
		return "INSERT INTO " + table + cols + " ON DUPLICATE KEY UPDATE quota=quota"
	case DB_POSTGRES:
		return "INSERT INTO " + table + cols + " ON CONFLICT (type, item) DO NOTHING"
	}
	panic("Unknown database")
}

// nextQuota refills the bucket since the last message and then counts the
// current one. The clamp applies to the refill only, so a message arriving
// after a long idle period is still counted instead of being free.
func nextQuota(quota, max float64, deltaT int64) float64 {
	refilled := math.Max(0.0, quota-float64(deltaT)*max/3600.0)
	return refilled + 1.0
}

func sender_permitted(ctx context.Context, xdata connData, dbc *sql.Conn) bool {
	if xdata.sender == "" {
		return true
	}
	var cnt = 0
	err := dbc.QueryRowContext(ctx, qfix("SELECT count(sender) FROM "+cfg["badmailfrom_table"]+" where lower($1) like lower(sender)"), xdata.sender).Scan(&cnt)
	if err != nil {
		xlog.Errorf("Bad sender lookup failed, failing open: %s", err.Error())
		return failOpen
	}
	return cnt == 0
}

func recipient_permitted(ctx context.Context, xdata connData, dbc *sql.Conn) bool {
	if xdata.rcpt == "" {
		return true
	}
	var cnt = 0
	err := dbc.QueryRowContext(ctx, qfix("SELECT count(rcpt) FROM "+cfg["badmailto_table"]+" where lower($1) like lower(rcpt)"), xdata.rcpt).Scan(&cnt)
	if err != nil {
		xlog.Errorf("Bad recipient lookup failed, failing open: %s", err.Error())
		return failOpen
	}
	return cnt == 0
}

func policy_verify(ctx context.Context, xdata connData, dbc *sql.Conn) string {
	var xtype, xitem string
	sender_accounting, err_a := strconv.ParseInt(cfg["sender_accounting"], 10, 8)
	if err_a != nil {
		sender_accounting = 0
	}

	if !sender_permitted(ctx, xdata, dbc) {
		xlog.Infof("Rejecting bad sender %s", xdata.sender)
		return "REJECT bad sender"
	}
	if !recipient_permitted(ctx, xdata, dbc) {
		xlog.Infof("Rejecting bad recipient %s", xdata.rcpt)
		return "REJECT bad recipient"
	}
	switch {
	case xdata.sasl_user != "":
		if *xdebug {
			fmt.Println("Using username: ", xdata.sasl_user)
		}
		xtype = "U"
		xitem = xdata.sasl_user
	case xdata.sender != "" && sender_accounting == 1:
		if *xdebug {
			fmt.Println("Using Sender: ", xdata.sender)
		}
		xtype = "S"
		xitem = xdata.sender
	case xdata.ip_address != "":
		if *xdebug {
			fmt.Println("Using IP: ", xdata.ip_address)
		}
		xtype = "I"
		xitem = xdata.ip_address
	default:
		return "REJECT no credentials"
	}
	var repu_logmsg string
	var repu_ok bool
	if repu_ok, repu_logmsg = verify_reputation(ctx, xdata.sender, xdata.ip_address); !repu_ok {
		return "REJECT bad reputation"
	}
	xmutex.Lock()
	defer xmutex.Unlock()
	tx, err := dbc.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		xlog.Error("TRANSACTION ERROR:" + err.Error())
		if *xdebug {
			fmt.Println("ERROR STARTING TRANSACTION:", err.Error())
		}
		return "DUNNO"
	}
	defer tx.Rollback() // no-op after a successful Commit

	res, err := tx.ExecContext(ctx, qfix(insertPolicyQuery(cfg["policy_table"])), xtype, xitem, cfg["defaultquota"])
	if err != nil {
		xlog.Errorf("INSERT ERROR: %s", err.Error())
		if *xdebug {
			fmt.Println("ERROR INSERTING:", err.Error())
		}
		return "DUNNO"
	}
	if n, err := res.RowsAffected(); err == nil && n > 0 {
		xlog.Infof("New item: %s:%s", xtype, xitem)
	}

	q := fmt.Sprintf("SELECT max, quota, %s, %s FROM %s where type=$1 and item=$2 FOR UPDATE", unix_tstamp("ts"), unix_tstamp("now()"), cfg["policy_table"])
	if *xdebug {
		fmt.Printf(":: %s :: WITH <%s,%s>\n", q, xtype, xitem)
	}
	var maxVal, quotaVal sql.NullFloat64
	var tsVal, nowVal sql.NullInt64
	if err := tx.QueryRowContext(ctx, qfix(q), xtype, xitem).Scan(&maxVal, &quotaVal, &tsVal, &nowVal); err != nil {
		xlog.Errorf("SELECT ERROR: %s", err.Error())
		return "DUNNO"
	}
	if !nowVal.Valid {
		xlog.Error("SELECT ERROR: database returned no current time")
		return "DUNNO"
	}
	i_now := nowVal.Int64
	last_ts := i_now
	if tsVal.Valid {
		last_ts = tsVal.Int64
	}
	fmax := 0.0
	if maxVal.Valid {
		fmax = maxVal.Float64
	} else if fmax, err = strconv.ParseFloat(cfg["defaultquota"], 64); err != nil {
		xlog.Errorf("Invalid defaultquota %q: %s", cfg["defaultquota"], err.Error())
		return "DUNNO"
	}
	fquota := 0.0
	if quotaVal.Valid {
		fquota = quotaVal.Float64
	}
	if *xdebug {
		fmt.Println("DECODED: ", fmax, fquota, last_ts, i_now)
	}

	delta_t := i_now - last_ts
	if *xdebug {
		fmt.Println("DeltaT: ", delta_t)
	}
	fquota = nextQuota(fquota, fmax, delta_t)
	if *xdebug {
		fmt.Println("NEW QUOTA: ", fquota)
	}
	if fquota > fmax {
		xlog.Infof("DEFERRING overquota for item %s:%s [%.2f/%.2f]", xtype, xitem, fquota, fmax)
		return "DEFER quota exceeded"
	}
	_, err = tx.ExecContext(ctx, qfix("UPDATE "+cfg["policy_table"]+" set quota=$1, ts=now() where type=$2 and item=$3"), fquota, xtype, xitem)
	if err != nil {
		xlog.Error("UPDATE ERROR: " + err.Error())
		if *xdebug {
			fmt.Println("ERROR UPDATING:", err.Error())
		}
		return "DUNNO"
	}
	logmsg := fmt.Sprintf("Updating quota for item %s:%s [%.2f/%.2f]. Sender: <%s>; Client IP: <%s>; SASL_username: <%s>", xtype, xitem, fquota, fmax, xdata.sender, xdata.ip_address, xdata.sasl_user)
	if repu_logmsg != "" {
		logmsg += repu_logmsg
	}
	if err := tx.Commit(); err != nil {
		xlog.Errorf("COMMIT ERROR: %s", err.Error())
		if *xdebug {
			fmt.Println("ERROR COMMITTING:", err.Error())
		}
		return "DUNNO"
	}
	xlog.Info(logmsg)
	return "DUNNO" // not OK so we can pipe more checks in postfix

}

// Handles incoming requests.
func handleRequest(conn net.Conn, db *sql.DB) {
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(requestReadTimeout))

	var xdata connData
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 4096), requestMaxLine)
	for sc.Scan() {
		s := strings.TrimSpace(sc.Text())
		s = strings.ToLower(s)
		if s == "" {
			break
		}
		key, value, found := strings.Cut(s, "=")
		if !found {
			xlog.Error("Error processing line")
			continue
		}
		// if (*xdebug) { fmt.Println("..", s, ":", key,"->",value) }
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		switch key {
		case "sasl_username":
			xdata.sasl_user = value
		case "client_address":
			xdata.ip_address = value
		case "sender":
			xdata.sender = value
		case "recipient":
			xdata.rcpt = value
		}
	}
	if err := sc.Err(); err != nil {
		xlog.Errorf("Error reading request: %s", err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dbc, err := db.Conn(ctx)
	if err != nil {
		xlog.Errorf("Error acquiring DB connection: %s", err.Error())
		conn.Write([]byte("action=DUNNO\n\n"))
		return
	}
	defer dbc.Close()
	if err := fixSession(ctx, dbc); err != nil {
		xlog.Errorf("Error setting DB session: %s", err.Error())
		conn.SetWriteDeadline(time.Now().Add(requestWriteTimeout))
		conn.Write([]byte("action=DUNNO\n\n"))
		return
	}
	resp := policy_verify(ctx, xdata, dbc)
	conn.SetWriteDeadline(time.Now().Add(requestWriteTimeout))
	if _, err := conn.Write([]byte(formatPolicyResponse(resp))); err != nil {
		xlog.Errorf("Error writing response: %s", err.Error())
	}
}

// formatPolicyResponse renders a policy decision in the Postfix protocol
// format. The first word is the action; any remaining words must be sent as
// the text attribute, otherwise Postfix ignores them.
func formatPolicyResponse(resp string) string {
	action, text, found := strings.Cut(resp, " ")
	if !found {
		return fmt.Sprintf("action=%s\n\n", action)
	}
	return fmt.Sprintf("action=%s text=%s\n\n", action, text)
}
