package main

import (
	"fmt"
	"log"
	"log/syslog"
)

const (
	LOG_SYSLOG = iota
	LOG_STDERR
)

type logger struct {
	mode int
	sys  *syslog.Writer
}

func newLogger(mode string) *logger {
	var md = LOG_SYSLOG
	switch mode {
	case "stderr", "console":
		md = LOG_STDERR
	}
	l := logger{mode: md}
	if l.mode == LOG_SYSLOG {
		var err error
		l.sys, err = syslog.New(syslog.LOG_INFO|syslog.LOG_MAIL, "POLKA")
		if err != nil {
			panic("Unable to setup system logger")
		}
	}
	return &l
}

func (l *logger) Error(e string) {
	if l.mode == LOG_SYSLOG {
		l.sys.Err(e)
	} else {
		log.Print(e)
	}
}
func (l *logger) Errorf(format string, args ...any) {
	if l.mode == LOG_SYSLOG {
		l.sys.Err(fmt.Sprintf(format, args...))
	} else {
		log.Printf(format, args...)
	}
}

func (l *logger) Info(e string) {
	if l.mode == LOG_SYSLOG {
		l.sys.Info(e)
	} else {
		log.Print(e)
	}
}

func (l *logger) Infof(format string, args ...any) {
	if l.mode == LOG_SYSLOG {
		l.sys.Info(fmt.Sprintf(format, args...))
	} else {
		log.Printf(format, args...)
	}
}
