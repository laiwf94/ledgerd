package main

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

// TestNightlyWorkflow holds the nightly CI job (.github/workflows/nightly.yml)
// to the flags histcheck takes, so renaming or tightening a flag cannot
// leave the job broken until it next runs at night, and to the run the
// roadmap asks for: 30 minutes under random kills, with the history kept.
func TestNightlyWorkflow(t *testing.T) {
	data, err := os.ReadFile("../../.github/workflows/nightly.yml")
	if err != nil {
		t.Fatal(err)
	}
	args := nightlyArgs(t, string(data))
	vars := map[string]string{
		`"$RUNNER_TEMP/bin/ledgerd"`: "ledgerd",
		`"$DURATION"`:                "30m",
		`"$seed"`:                    "20261229",
		`"$out/data"`:                "data",
		`"$out/history.ndjson"`:      "history.ndjson",
	}
	for i, a := range args {
		if v, ok := vars[a]; ok {
			args[i] = v
		} else if strings.ContainsAny(a, `"'$`) {
			t.Fatalf("argument %q of the nightly run is not one this test knows", a)
		}
	}
	cfg, err := parse(args, io.Discard)
	if err != nil {
		t.Fatalf("the nightly run's flags %q: %v", args, err)
	}
	if cfg.bin != "ledgerd" || cfg.dir != "data" || cfg.history != "history.ndjson" || cfg.seed != 20261229 {
		t.Fatalf("nightly run config %+v", cfg)
	}
	if cfg.killMax > 10*time.Second || cfg.rate == 0 {
		t.Fatalf("the nightly run must kill the server often and limit its rate: %+v", cfg)
	}
	if !strings.Contains(string(data), "DURATION: ${{ inputs.duration || '30m' }}") ||
		!strings.Contains(string(data), "default: 30m") || !strings.Contains(string(data), "- cron: ") {
		t.Fatal("the nightly job must run every night for 30 minutes by default")
	}
}

// nightlyArgs returns the arguments of the histcheck command in the
// workflow: the line that runs the binary and its continuation lines, up
// to the redirection.
func nightlyArgs(t *testing.T, workflow string) []string {
	t.Helper()
	var cmd strings.Builder
	in := false
	for _, line := range strings.Split(workflow, "\n") {
		line = strings.TrimSpace(line)
		if !in && !strings.HasPrefix(line, `"$RUNNER_TEMP/bin/histcheck" `) {
			continue
		}
		in = true
		more := strings.HasSuffix(line, `\`)
		cmd.WriteString(strings.TrimSuffix(line, `\`) + " ")
		if !more {
			break
		}
	}
	if !in {
		t.Fatal("no histcheck command in the nightly workflow")
	}
	fields := strings.Fields(cmd.String())
	for i, f := range fields {
		if strings.HasPrefix(f, "2>") || f == "|" {
			fields = fields[:i]
			break
		}
	}
	return fields[1:]
}
