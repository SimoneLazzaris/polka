package main

import (
	"fmt"
	"log"
	"log/syslog"
	"os"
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
	if md == LOG_SYSLOG && !syslogAvailable() {
		log.Print("syslog socket /dev/log not available, logging to stderr")
		md = LOG_STDERR
	}
	l := logger{mode: md}
	if l.mode == LOG_SYSLOG {
		var err error
		l.sys, err = syslog.New(syslog.LOG_INFO|syslog.LOG_MAIL, "POLKA")
		if err != nil {
			log.Printf("unable to connect to syslog, logging to stderr: %s", err)
			l.mode = LOG_STDERR
		}
	}
	return &l
}

// syslogAvailable reports whether the local syslog socket exists. Containers
// and non-systemd hosts usually do not provide one.
func syslogAvailable() bool {
	fi, err := os.Stat("/dev/log")
	return err == nil && !fi.IsDir()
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
