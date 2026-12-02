package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

const defaultCfgfile = "/usr/local/etc/polka.cf"

const (
	DB_MYSQL = iota
	DB_POSTGRES
	DB_OTHER
)

var cfg map[string]string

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
