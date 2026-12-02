package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTestCfg(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "polka.cf")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestInitCfg(t *testing.T) {
	old := cfg
	t.Cleanup(func() { cfg = old })

	path := writeTestCfg(t, "# comment line\n port = 9093 \ndbpass=p=a=s\n\nno-separator\nlast=value-without-newline")
	InitCfg(path)

	want := map[string]string{
		"port":   "9093",
		"dbpass": "p=a=s",
		"last":   "value-without-newline",
	}
	for key, value := range want {
		if got := cfg[key]; got != value {
			t.Errorf("cfg[%q] = %q, want %q", key, got, value)
		}
	}
	if _, ok := cfg["no-separator"]; ok {
		t.Error("line without '=' should be ignored")
	}
	if len(cfg) != len(want) {
		t.Errorf("parsed %d settings, want %d: %v", len(cfg), len(want), cfg)
	}
}

func TestInitCfgMissingFilePanics(t *testing.T) {
	old := cfg
	t.Cleanup(func() { cfg = old })

	defer func() {
		if recover() == nil {
			t.Fatal("InitCfg should panic when the file is missing")
		}
	}()
	InitCfg(filepath.Join(t.TempDir(), "missing.cf"))
}

func validTestCfg() map[string]string {
	return map[string]string{
		"port":              "9093",
		"bind":              "127.0.0.1",
		"defaultquota":      "500",
		"dbhost":            "127.0.0.1",
		"dbport":            "3306",
		"dbname":            "policy",
		"dbuser":            "polka",
		"policy_table":      "relay_policy",
		"badmailfrom_table": "badmailfrom",
		"badmailto_table":   "badmailto",
	}
}

func TestValidateConfig(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(map[string]string)
		wantErr string
	}{
		{"valid", func(map[string]string) {}, ""},
		{"valid postgres schema-qualified", func(m map[string]string) {
			m["dbtype"] = "postgres"
			m["policy_table"] = "mail.relay_policy"
		}, ""},
		{"valid sender accounting", func(m map[string]string) { m["sender_accounting"] = "1" }, ""},
		{"missing port", func(m map[string]string) { delete(m, "port") }, "missing required setting(s): port"},
		{"missing several", func(m map[string]string) {
			delete(m, "dbhost")
			delete(m, "dbuser")
		}, "dbhost, dbuser"},
		{"non numeric port", func(m map[string]string) { m["port"] = "smtp" }, "port must be"},
		{"port out of range", func(m map[string]string) { m["port"] = "70000" }, "port must be"},
		{"non numeric dbport", func(m map[string]string) { m["dbport"] = "abc" }, "dbport must be"},
		{"zero defaultquota", func(m map[string]string) { m["defaultquota"] = "0" }, "defaultquota must be"},
		{"non numeric defaultquota", func(m map[string]string) { m["defaultquota"] = "lots" }, "defaultquota must be"},
		{"unknown dbtype", func(m map[string]string) { m["dbtype"] = "oracle" }, "dbtype must be"},
		{"injection in table name", func(m map[string]string) { m["policy_table"] = "relay_policy; DROP TABLE x" }, "policy_table is not a valid table name"},
		{"space in table name", func(m map[string]string) { m["badmailto_table"] = "bad mailto" }, "badmailto_table is not a valid table name"},
		{"non numeric sender accounting", func(m map[string]string) { m["sender_accounting"] = "many" }, "sender_accounting must be numeric"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			old := cfg
			t.Cleanup(func() { cfg = old })
			cfg = validTestCfg()
			tc.mutate(cfg)

			err := validateConfig()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("validateConfig() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateConfig() = nil, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validateConfig() = %q, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
