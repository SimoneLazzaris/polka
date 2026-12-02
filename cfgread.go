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
	rd := bufio.NewReader(f)
	for {
		lin, err := rd.ReadString('\n')
		if err != nil {
			break
		}
		lin = strings.Trim(lin, " \n\r")
		vv := strings.SplitN(lin, "=", 2)
		if len(vv) < 2 {
			continue
		}
		cfg[vv[0]] = vv[1]
	}
}
