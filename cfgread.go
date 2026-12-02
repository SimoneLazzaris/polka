package main

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
)

const defaultCfgfile = "/usr/local/etc/polka.cf"

const (
	DB_MYSQL = iota
	DB_POSTGRES
	DB_OTHER
)

var cfg map[string]string

var tableNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

func InitCfg(path string) {
	cfg = make(map[string]string)
	f, err := os.Open(path)
	if err != nil {
		panic(fmt.Sprintf("Unable to read configuration file %s: %s", path, err))
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		lin := strings.TrimSpace(sc.Text())
		if lin == "" || strings.HasPrefix(lin, "#") {
			continue
		}
		key, val, found := strings.Cut(lin, "=")
		if !found {
			continue
		}
		cfg[strings.TrimSpace(key)] = strings.TrimSpace(val)
	}
	if err := sc.Err(); err != nil {
		panic(fmt.Sprintf("Unable to read configuration file %s: %s", path, err))
	}
}

// validateConfig rejects obviously broken configurations at startup instead
// of failing on the first policy request.
func validateConfig() error {
	required := []string{
		"port", "dbhost", "dbport", "dbname", "dbuser", "defaultquota",
		"policy_table", "badmailfrom_table", "badmailto_table",
	}
	var missing []string
	for _, key := range required {
		if strings.TrimSpace(cfg[key]) == "" {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required setting(s): %s", strings.Join(missing, ", "))
	}
	if port, err := strconv.Atoi(cfg["port"]); err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("port must be a number between 1 and 65535, got %q", cfg["port"])
	}
	if _, err := strconv.Atoi(cfg["dbport"]); err != nil {
		return fmt.Errorf("dbport must be numeric, got %q", cfg["dbport"])
	}
	if quota, err := strconv.ParseFloat(cfg["defaultquota"], 64); err != nil || quota <= 0 {
		return fmt.Errorf("defaultquota must be a positive number, got %q", cfg["defaultquota"])
	}
	if dbtype, ok := cfg["dbtype"]; ok && dbtype != "mysql" && dbtype != "postgres" {
		return fmt.Errorf("dbtype must be mysql or postgres, got %q", dbtype)
	}
	for _, key := range []string{"policy_table", "badmailfrom_table", "badmailto_table"} {
		if !tableNameRe.MatchString(cfg[key]) {
			return fmt.Errorf("%s is not a valid table name: %q", key, cfg[key])
		}
	}
	if accounting, ok := cfg["sender_accounting"]; ok && accounting != "" {
		if _, err := strconv.ParseInt(accounting, 10, 8); err != nil {
			return fmt.Errorf("sender_accounting must be numeric, got %q", accounting)
		}
	}
	return nil
}
