package main

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func cliTestArgs() []string {
	return []string{"-a", "127.0.0.1", "-p", "5001", "--ts", "500", "--tff", "100", "--tcp", "700", "-r", "4"}
}

func TestCLIValidFlags(t *testing.T) {
	cfg, err := parseFlags(cliTestArgs())
	if err != nil {
		t.Fatal(err)
	}
	want := Config{Address: "127.0.0.1:5001", StabilizeInterval: 500 * time.Millisecond, FixFingersInterval: 100 * time.Millisecond, CheckPredInterval: 700 * time.Millisecond, SuccessorCount: 4}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
	dataCfg, dataErr := parseFlags(append(cliTestArgs(), "-data", filepath.Join(t.TempDir(), "node-data")))
	if dataErr != nil || dataCfg.StorageRoot == "" {
		t.Fatalf("storage directory flag: %+v, %v", dataCfg, dataErr)
	}

	cfg, err = parseFlags(append(cliTestArgs(), "--ja", "127.0.0.1", "--jp", "5002", "-i", "0xabcdef"))
	if err != nil || cfg.JoinAddress != "127.0.0.1:5002" || cfg.IDOverride != "abcdef" {
		t.Fatalf("join config: %+v, %v", cfg, err)
	}
	if _, err := NewNode(cfg, call); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"-a", "::1", "-p", "65535", "--ts", "1", "--tff", "60000", "--tcp", "1", "-r", "32"}, {"-p", "1", "-r", "1", "-i", strings.Repeat("f", 40)}} {
		if _, err := parseFlags(append(cliTestArgs(), args...)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCLIInvalidFlags(t *testing.T) {
	cases := [][]string{{"-a", "not-an-ip"}, {"-p", "0"}, {"-p", "65536"}, {"--ts", "0"}, {"--ts", "60001"}, {"--tff", "0"}, {"--tff", "60001"}, {"--tcp", "0"}, {"--tcp", "60001"}, {"-r", "0"}, {"-r", "33"}, {"--ja", "127.0.0.1"}, {"--jp", "5002"}, {"--ja", "bad", "--jp", "5002"}, {"--ja", "127.0.0.1", "--jp", "65536"}, {"-i", "xyz"}, {"-i", "-1"}, {"-i", "0x"}, {"-i", "1" + strings.Repeat("0", 40)}, {"--unknown"}, {"-p", "abc"}, {"extra"}}
	for _, args := range cases {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			if _, err := parseFlags(append(cliTestArgs(), args...)); err == nil {
				t.Fatalf("accepted invalid flags %v", args)
			}
		})
	}
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing flags accepted")
	}
}
