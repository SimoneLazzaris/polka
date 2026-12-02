package main

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"math"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"

	//	"log"
	"flag"
	"sync"

	"github.com/coreos/go-systemd/daemon"
)

type connData struct {
	sasl_user  string
	ip_address string
	sender     string
	rcpt       string
}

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
	flag.Parse()
	InitCfg(*xconfig)
	InitReputation()
}

func main() {
	if *xdebug {
		fmt.Println("Starting in debug mode")
	}
	xlog = newLogger(cfg["logtype"])
	// Listen for incoming connections.
	l, err := net.Listen("tcp", cfg["bind"]+":"+cfg["port"])
	if err != nil {
		fmt.Println("Error listening:", err.Error())
		os.Exit(1)
	}
	defer l.Close()
	notifySystemd()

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

	for {
		// Listen for an incoming connection.
		conn, err := l.Accept()
		if err != nil {
			xlog.Errorf("Error accepting: %s", err.Error())
			os.Exit(1)
		}
		// Handle connections in a new goroutine.
		go handleRequest(conn, db)
	}
}

// notifySystemd sends the readiness notification only when running under a
// service manager that requested it. SdNotify itself also no-ops without
// NOTIFY_SOCKET, but checking here makes the intent explicit and lets us log
// real delivery failures.
func notifySystemd() {
	if os.Getenv("NOTIFY_SOCKET") == "" {
		return
	}
	if *xdebug {
		fmt.Println("Notifying systemd of readiness")
	}
	if _, err := daemon.SdNotify(false, daemon.SdNotifyReady); err != nil {
		xlog.Errorf("Error notifying systemd: %s", err.Error())
	}
}

func make_connstring(dbtype int) string {
	switch dbtype {
	case DB_MYSQL:
		return fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?autocommit=true", cfg["dbuser"], cfg["dbpass"], cfg["dbhost"], cfg["dbport"], cfg["dbname"])
	case DB_POSTGRES:
		return fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable", cfg["dbhost"], cfg["dbport"], cfg["dbuser"], cfg["dbpass"], cfg["dbname"])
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

func qfix(q string) string {
	m := regexp.MustCompile(`\$\d+`)
	if xdbtype == DB_MYSQL {
		res := m.ReplaceAllString(q, "?")
		return res
	}
	return q
}

// fixSession applies per-connection settings. It must run on the same
// *sql.Conn that the following transaction uses, because database/sql pools
// connections and session state is not guaranteed to persist across calls.
func fixSession(ctx context.Context, dbc *sql.Conn) error {
	if xdbtype != DB_MYSQL {
		// PostgreSQL: timezone and isolation are set through the DSN, and
		// "set time_zone" is not a valid PostgreSQL statement.
		return nil
	}
	if _, err := dbc.ExecContext(ctx, "set time_zone='+00:00'"); err != nil { // timezone UTC
		return err
	}
	if _, err := dbc.ExecContext(ctx, "set session TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
		return err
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
func sender_permitted(ctx context.Context, xdata connData, dbc *sql.Conn) bool {
	if xdata.sender == "" {
		return true
	}
	var cnt = 0
	err := dbc.QueryRowContext(ctx, qfix("SELECT count(sender) FROM "+cfg["badmailfrom_table"]+" where $1 like sender"), xdata.sender).Scan(&cnt)
	if err != nil {
		xlog.Errorf("ERROR: %s", err.Error())
		return true
	}
	return cnt == 0
}

func recipient_permitted(ctx context.Context, xdata connData, dbc *sql.Conn) bool {
	if xdata.rcpt == "" {
		return true
	}
	var cnt = 0
	err := dbc.QueryRowContext(ctx, qfix("SELECT count(rcpt) FROM "+cfg["badmailto_table"]+" where $1 like rcpt"), xdata.rcpt).Scan(&cnt)
	if err != nil {
		xlog.Errorf("ERROR: %s", err.Error())
		return true
	}
	return cnt == 0
}

func policy_verify(ctx context.Context, xdata connData, dbc *sql.Conn) string {
	var xtype, xitem, mx, quota, ts, s_now string
	var fmax, fquota float64
	var last_ts, i_now int64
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
	if repu_ok, repu_logmsg = verify_reputation(xdata.sender, xdata.ip_address); !repu_ok {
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
	q := fmt.Sprintf("SELECT max, quota, %s, %s FROM %s where type=$1 and item=$2 FOR UPDATE", unix_tstamp("ts"), unix_tstamp("now()"), cfg["policy_table"])
	if *xdebug {
		fmt.Printf(":: %s :: WITH <%s,%s>\n", q, xtype, xitem)
	}
	err = tx.QueryRow(qfix(q), xtype, xitem).Scan(&mx, &quota, &ts, &s_now)
	switch {
	case err == sql.ErrNoRows:
		if *xdebug {
			fmt.Println("NOT FOUND")
		}
		xlog.Infof("New item: %s:%s", xtype, xitem)
		fmax, _ = strconv.ParseFloat(cfg["defaultquota"], 64)
		fquota = 0
		// Use the database clock, like the rest of the quota math, so client
		// clock skew cannot inflate the refill of a brand-new entry.
		if err := tx.QueryRow(qfix("SELECT " + unix_tstamp("now()"))).Scan(&s_now); err != nil {
			xlog.Errorf("ERROR READING DB TIME: %s", err.Error())
			return "DUNNO"
		}
		i_now, _ = strconv.ParseInt(s_now, 10, 64)
		last_ts = i_now
		_, err = tx.Exec(qfix("INSERT INTO "+cfg["policy_table"]+" (type, item, max, quota, ts) values ($1, $2, $3, 0, now())"), xtype, xitem, cfg["defaultquota"])
		if err != nil {
			xlog.Errorf("INSERT ERROR: %s", err.Error())
			if *xdebug {
				fmt.Println("ERROR INSERTING:", err.Error())
			}
			return "DUNNO"
		}
	case err != nil:
		xlog.Errorf("ERROR: %s", err.Error())
		return "DUNNO"
	default:
		if *xdebug {
			fmt.Println("FOUND: ", mx, quota, ts)
		}
		fmax, _ = strconv.ParseFloat(mx, 64)
		fquota, _ = strconv.ParseFloat(quota, 64)
		last_ts, _ = strconv.ParseInt(ts, 10, 64)
		i_now, _ = strconv.ParseInt(s_now, 10, 64)
		if *xdebug {
			fmt.Println("DECODED: ", fmax, fquota, last_ts)
		}
	}
	delta_t := i_now - last_ts
	if *xdebug {
		fmt.Println("DeltaT: ", delta_t)
	}
	fquota = math.Max(0.0, fquota-(float64(delta_t)*fmax/3600.0)+1.0)
	if *xdebug {
		fmt.Println("NEW QUOTA: ", fquota)
	}
	if fquota > fmax {
		xlog.Infof("DEFERRING overquota for item %s:%s [%.2f/%.2f]", xtype, xitem, fquota, fmax)
		return "DEFER quota exceeded"
	}
	_, err = tx.Exec(qfix("UPDATE "+cfg["policy_table"]+" set quota=$1, ts=now() where type=$2 and item=$3"), fquota, xtype, xitem)
	if err != nil {
		xlog.Error("UPDATE ERROR" + err.Error())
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
	var xdata connData
	reader := bufio.NewReader(conn)
	for {
		s, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println("Error reading:", err.Error())
			break
		}
		s = strings.Trim(s, " \n\r")
		s = strings.ToLower(s)
		if s == "" {
			break
		}
		vv := strings.SplitN(s, "=", 2)
		if len(vv) < 2 {
			fmt.Println("Error processing line")
			continue
		}
		// if (*xdebug) { fmt.Println("..", s, ":", vv[0],"->",vv[1]) }
		vv[0] = strings.Trim(vv[0], " \n\r")
		vv[1] = strings.Trim(vv[1], " \n\r")
		switch vv[0] {
		case "sasl_username":
			xdata.sasl_user = vv[1]
		case "client_address":
			xdata.ip_address = vv[1]
		case "sender":
			xdata.sender = vv[1]
		case "recipient":
			xdata.rcpt = vv[1]
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dbc, err := db.Conn(ctx)
	if err != nil {
		xlog.Errorf("Error acquiring DB connection: %s", err.Error())
		conn.Write([]byte("action=DUNNO\n\n"))
		conn.Close()
		return
	}
	defer dbc.Close()
	if err := fixSession(ctx, dbc); err != nil {
		xlog.Errorf("Error setting DB session: %s", err.Error())
	}
	resp := policy_verify(ctx, xdata, dbc)
	conn.Write([]byte(formatPolicyResponse(resp)))
	conn.Close()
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
