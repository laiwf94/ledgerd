package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// monitoringDir holds the monitoring stack: Prometheus rules and config,
// the Grafana dashboard and its provisioning, and the Compose file.
const monitoringDir = "../../deploy/monitoring"

// monitoringFile reads a file of the monitoring stack.
func monitoringFile(t *testing.T, rel string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(monitoringDir, rel))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// dashboard is the part of a Grafana dashboard the checks read.
type dashboard struct {
	UID        string           `json:"uid"`
	Title      string           `json:"title"`
	Panels     []dashboardPanel `json:"panels"`
	Templating struct {
		List []struct {
			Name  string `json:"name"`
			Type  string `json:"type"`
			Query any    `json:"query"`
		} `json:"list"`
	} `json:"templating"`
}

type dashboardPanel struct {
	ID         int    `json:"id"`
	Type       string `json:"type"`
	Title      string `json:"title"`
	Datasource *struct {
		UID string `json:"uid"`
	} `json:"datasource"`
	GridPos struct{ H, W, X, Y int } `json:"gridPos"`
	Targets []struct {
		RefID      string `json:"refId"`
		Expr       string `json:"expr"`
		Datasource *struct {
			UID string `json:"uid"`
		} `json:"datasource"`
	} `json:"targets"`
}

var (
	metricName    = regexp.MustCompile(`\b(?:ledgerd|go|process)_[a-z0-9_]+\b`)
	recordingName = regexp.MustCompile(`\bledgerd:[a-z0-9_:]+\b`)
	// A selector with its matchers: name{label="value",...}.
	selector = regexp.MustCompile(`\b((?:ledgerd|go|process)_[a-z0-9_]+)\{([^}]*)\}`)
	matcher  = regexp.MustCompile(`(\w+)\s*=\s*"([^"]*)"`)
	// A series a panel reads, recorded or not, with its selector if any.
	panelSeries = regexp.MustCompile(`\b(up|(?:ledgerd|go|process)_[a-z0-9_]+|ledgerd:[a-z0-9_:]+)(\{[^}]*\})?`)
)

// The dashboard, the rules and the Compose stack fit together, and every
// metric they name, and every label value they select on, is exposed by a
// running leader or follower configured as the stack configures them.
func TestMonitoringStack(t *testing.T) {
	rulesFiles := []string{"prometheus/ledgerd.rules.yml", "prometheus/replication.rules.yml"}
	var rules []byte
	for _, f := range rulesFiles {
		rules = append(rules, monitoringFile(t, f)...)
		rules = append(rules, '\n')
	}
	checkAlerts(t, rules)
	exprs := checkDashboard(t)

	// Recording rules the dashboard and the rules use are defined once.
	defined := map[string]int{}
	for _, m := range regexp.MustCompile(`(?m)^\s*- record: (\S+)$`).FindAllSubmatch(rules, -1) {
		defined[string(m[1])]++
	}
	for name, n := range defined {
		if n != 1 {
			t.Errorf("recording rule %s is defined %d times", name, n)
		}
	}
	used := map[string]bool{}
	for _, src := range append([]string{string(rules)}, exprs...) {
		for _, m := range recordingName.FindAllString(src, -1) {
			used[m] = true
			if defined[m] == 0 {
				t.Errorf("%s is used but no rule records it", m)
			}
		}
	}
	for name := range defined {
		if !used[name] && !strings.Contains(strings.Join(exprs, "\n"), name) {
			// Every recording rule should be read by an alert or a panel.
			t.Errorf("recording rule %s is used by no alert and no panel", name)
		}
	}

	scrapeKey := checkComposeAndPrometheus(t, rulesFiles)

	// The metrics and label values named anywhere in the rules and the
	// dashboard.
	sources := append([]string{string(rules)}, exprs...)
	names := map[string]bool{}
	type sel struct{ name, label, value string }
	selected := map[sel]bool{}
	for _, src := range sources {
		for _, m := range metricName.FindAllString(src, -1) {
			names[m] = true
		}
		for _, m := range selector.FindAllStringSubmatch(src, -1) {
			for _, lm := range matcher.FindAllStringSubmatch(m[2], -1) {
				if lm[1] == "instance" || lm[1] == "job" {
					continue // Prometheus' own target labels
				}
				selected[sel{m[1], lm[1], lm[2]}] = true
			}
		}
	}
	if len(names) < 40 || len(selected) < 6 {
		t.Fatalf("the rules and dashboard name %d metrics and %d label selections; they are not what this test expects", len(names), len(selected))
	}

	series := runMonitoredPair(t, scrapeKey)
	exposed := map[string]bool{}
	labelled := map[sel]bool{}
	for _, s := range series {
		exposed[s.name] = true
		for k, v := range s.labels {
			labelled[sel{s.name, k, v}] = true
		}
	}
	for name := range names {
		if !exposed[name] {
			if name == "process_resident_memory_bytes" && runtime.GOOS != "linux" {
				continue // read from /proc
			}
			t.Errorf("%s is used by the rules or the dashboard but neither the leader nor the follower exposes it", name)
		}
	}
	for s := range selected {
		if !labelled[s] {
			t.Errorf("the rules or the dashboard select %s{%s=%q}, which no server exposes", s.name, s.label, s.value)
		}
	}
}

// checkAlerts checks that every alert is named once and has a severity, a
// summary and a description.
func checkAlerts(t *testing.T, rules []byte) {
	t.Helper()
	parts := regexp.MustCompile(`(?m)^\s*- alert: `).Split(string(rules), -1)[1:]
	if len(parts) < 15 {
		t.Fatalf("%d alerts; the rules are not what this test expects", len(parts))
	}
	seen := map[string]bool{}
	for _, p := range parts {
		name, _, _ := strings.Cut(p, "\n")
		// An alert ends where the next rule or group starts.
		if i := regexp.MustCompile(`(?m)^\s*- (record|name):`).FindStringIndex(p); i != nil {
			p = p[:i[0]]
		}
		if seen[name] {
			t.Errorf("alert %s is defined twice", name)
		}
		seen[name] = true
		sev := regexp.MustCompile(`(?m)^\s+severity: (\S+)$`).FindStringSubmatch(p)
		if sev == nil || !slices.Contains([]string{"page", "warn", "info"}, sev[1]) {
			t.Errorf("alert %s has severity %v, want page, warn or info", name, sev)
		}
		for _, field := range []string{"expr:", "summary:", "description:"} {
			if !strings.Contains(p, field) {
				t.Errorf("alert %s has no %s", name, field)
			}
		}
	}
	for _, want := range []string{"LedgerdDown", "LedgerdFenced", "LedgerdHighErrorRate", "LedgerdSlowFsync",
		"LedgerdBackupFailed", "LedgerdNoRecentBackup", "LedgerdFollowerLagging", "LedgerdAPIKeyExpiringSoon"} {
		if !seen[want] {
			t.Errorf("no alert %s", want)
		}
	}
}

// checkDashboard checks the dashboard's layout and returns every query it runs.
func checkDashboard(t *testing.T) []string {
	t.Helper()
	var d dashboard
	dec := json.NewDecoder(bytes.NewReader(monitoringFile(t, "grafana/dashboards/ledgerd.json")))
	if err := dec.Decode(&d); err != nil {
		t.Fatalf("dashboard: %v", err)
	}
	if d.UID != "ledgerd" || d.Title != "ledgerd" {
		t.Fatalf("dashboard uid %q, title %q", d.UID, d.Title)
	}
	var exprs []string
	vars := map[string]bool{}
	for _, v := range d.Templating.List {
		vars[v.Name] = true
		if q, ok := v.Query.(map[string]any); ok {
			exprs = append(exprs, fmt.Sprint(q["query"]))
		}
	}
	if !vars["datasource"] || !vars["instance"] {
		t.Fatalf("dashboard variables %v, want datasource and instance", vars)
	}
	ids := map[int]bool{}
	cells := map[[2]int]int{} // grid cell -> panel ID, to find overlaps
	graphs := 0
	for _, p := range d.Panels {
		if ids[p.ID] {
			t.Errorf("panel ID %d is used twice", p.ID)
		}
		ids[p.ID] = true
		g := p.GridPos
		if g.W < 1 || g.H < 1 || g.X < 0 || g.X+g.W > 24 || g.Y < 0 {
			t.Errorf("panel %q is placed at %+v, outside the 24-column grid", p.Title, g)
		}
		for x := g.X; x < g.X+g.W; x++ {
			for y := g.Y; y < g.Y+g.H; y++ {
				if other, ok := cells[[2]int{x, y}]; ok {
					t.Errorf("panel %q overlaps panel %d at column %d, row %d", p.Title, other, x, y)
				}
				cells[[2]int{x, y}] = p.ID
			}
		}
		if p.Type == "row" {
			continue
		}
		graphs++
		if p.Title == "" {
			t.Errorf("panel %d has no title", p.ID)
		}
		if p.Datasource == nil || p.Datasource.UID != "${datasource}" {
			t.Errorf("panel %q does not query the datasource variable", p.Title)
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %q has no queries", p.Title)
		}
		refs := map[string]bool{}
		for _, q := range p.Targets {
			if q.Expr == "" || q.RefID == "" || refs[q.RefID] {
				t.Errorf("panel %q has a query without an expression or with a repeated refId %q", p.Title, q.RefID)
			}
			refs[q.RefID] = true
			if q.Datasource == nil || q.Datasource.UID != "${datasource}" {
				t.Errorf("a query of panel %q does not use the datasource variable", p.Title)
			}
			if strings.Count(q.Expr, "(") != strings.Count(q.Expr, ")") || strings.Count(q.Expr, "{") != strings.Count(q.Expr, "}") {
				t.Errorf("panel %q: unbalanced query %s", p.Title, q.Expr)
			}
			// Every series a panel reads is narrowed to the chosen instances.
			for _, m := range panelSeries.FindAllStringSubmatch(q.Expr, -1) {
				if !strings.Contains(m[2], `instance=~"$instance"`) {
					t.Errorf("panel %q reads %s without the instance variable", p.Title, m[1])
				}
			}
			exprs = append(exprs, q.Expr)
		}
	}
	if graphs < 25 {
		t.Fatalf("%d panels; the dashboard is not what this test expects", graphs)
	}
	return exprs
}

// checkComposeAndPrometheus checks that the Compose file mounts what exists,
// that Prometheus loads exactly the rules files, and that its scrape key is
// a read-only key of keys.json that sees every account. It returns that key.
func checkComposeAndPrometheus(t *testing.T, rulesFiles []string) string {
	t.Helper()
	compose := string(monitoringFile(t, "compose.yml"))
	mounts := regexp.MustCompile(`(?m)^\s*- (\.{1,2}/[^:\s]*):(/[^:\s]+)`).FindAllStringSubmatch(compose, -1)
	if len(mounts) < 6 {
		t.Fatalf("%d bind mounts in compose.yml; it is not what this test expects", len(mounts))
	}
	targets := map[string]string{}
	for _, m := range mounts {
		if _, err := os.Stat(filepath.Join(monitoringDir, m[1])); err != nil {
			t.Errorf("compose.yml mounts %s, which does not exist: %v", m[1], err)
		}
		targets[m[2]] = m[1]
	}
	for target, source := range map[string]string{
		"/etc/prometheus": "./prometheus", "/etc/grafana/provisioning": "./grafana/provisioning",
		"/var/lib/grafana/dashboards": "./grafana/dashboards", "/etc/ledgerd/keys.json": "./keys.json",
	} {
		if targets[target] != source {
			t.Errorf("compose.yml mounts %q at %s, want %s", targets[target], target, source)
		}
	}
	for _, p := range regexp.MustCompile(`ports: \["([^"]+)"\]`).FindAllStringSubmatch(compose, -1) {
		if !strings.HasPrefix(p[1], "127.0.0.1:") {
			t.Errorf("compose.yml publishes %s beyond this machine", p[1])
		}
	}
	provider := string(monitoringFile(t, "grafana/provisioning/dashboards/dashboards.yml"))
	if !strings.Contains(provider, "path: /var/lib/grafana/dashboards") {
		t.Error("the dashboard provider does not read the mounted dashboards")
	}
	sources := string(monitoringFile(t, "grafana/provisioning/datasources/datasources.yml"))
	if !strings.Contains(sources, "url: http://prometheus:9090") || !strings.Contains(sources, "type: prometheus") {
		t.Error("Grafana has no Prometheus data source")
	}

	prom := string(monitoringFile(t, "prometheus/prometheus.yml"))
	block := regexp.MustCompile(`(?m)^rule_files:\n((?:\s+- \S+\n)+)`).FindStringSubmatch(prom)
	if block == nil {
		t.Fatal("prometheus.yml has no rule_files")
	}
	var loaded []string
	for _, m := range regexp.MustCompile(`- (\S+)`).FindAllStringSubmatch(block[1], -1) {
		loaded = append(loaded, "prometheus/"+m[1])
	}
	if !slices.Equal(loaded, rulesFiles) {
		t.Errorf("prometheus.yml loads %v, want %v", loaded, rulesFiles)
	}
	for _, target := range []string{"node1:8080", "node2:8080"} {
		if !strings.Contains(prom, `"`+target+`"`) || !strings.Contains(compose, "\n  "+strings.TrimSuffix(target, ":8080")+":\n") {
			t.Errorf("Prometheus scrapes %s, which compose.yml must run", target)
		}
	}
	cred := regexp.MustCompile(`(?m)^\s+credentials: (\S+)$`).FindStringSubmatch(prom)
	if cred == nil {
		t.Fatal("prometheus.yml has no scrape credentials")
	}
	var keys struct {
		Keys []struct {
			ID          string   `json:"id"`
			Digest      string   `json:"secret_sha256"`
			Permissions []string `json:"permissions"`
			Accounts    []string `json:"accounts"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(monitoringFile(t, "keys.json"), &keys); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(cred[1]))
	found := false
	for _, k := range keys.Keys {
		if k.Digest == hex.EncodeToString(sum[:]) {
			found = true
			if !slices.Equal(k.Permissions, []string{"read"}) || len(k.Accounts) > 0 {
				t.Errorf("the scrape key %s has permissions %v and accounts %v, want read on every account", k.ID, k.Permissions, k.Accounts)
			}
		}
	}
	if !found {
		t.Fatal("the scrape key in prometheus.yml is not in keys.json")
	}
	return cred[1]
}

// promSeries is one series of a scrape.
type promSeries struct {
	name   string
	labels map[string]string
	value  float64
}

// scrapeMetrics reads /metrics with key, in the text format or, with
// openMetrics, in OpenMetrics as Prometheus asks for it.
func scrapeMetrics(t *testing.T, base, key string, openMetrics bool) []promSeries {
	t.Helper()
	req, _ := http.NewRequest("GET", base+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+key)
	if openMetrics {
		req.Header.Set("Accept", "application/openmetrics-text;version=1.0.0;q=0.6,text/plain;version=0.0.4;q=0.3")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("scrape of %s: %d %s", base, resp.StatusCode, b)
	}
	if ct := resp.Header.Get("Content-Type"); openMetrics != strings.HasPrefix(ct, "application/openmetrics-text") {
		t.Fatalf("scrape of %s asking for OpenMetrics %v answered %s", base, openMetrics, ct)
	}
	var out []promSeries
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	labelRE := regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		line, _, _ = strings.Cut(line, " # ") // an exemplar
		s := promSeries{labels: map[string]string{}}
		rest := line
		if i := strings.IndexByte(line, '{'); i >= 0 {
			j := strings.LastIndexByte(line, '}')
			s.name = line[:i]
			for _, m := range labelRE.FindAllStringSubmatch(line[i+1:j], -1) {
				s.labels[m[1]] = m[2]
			}
			rest = strings.TrimSpace(line[j+1:])
		} else {
			s.name, rest, _ = strings.Cut(line, " ")
		}
		v, err := strconv.ParseFloat(strings.Fields(rest)[0], 64)
		if err != nil {
			t.Fatalf("scrape of %s: %q: %v", base, line, err)
		}
		s.value = v
		out = append(out, s)
	}
	return out
}

// value is the sum of the series named name whose labels include want.
func value(series []promSeries, name string, want map[string]string) (float64, bool) {
	var sum float64
	found := false
	for _, s := range series {
		if s.name != name {
			continue
		}
		match := true
		for k, v := range want {
			if s.labels[k] != v {
				match = false
			}
		}
		if match {
			sum += s.value
			found = true
		}
	}
	return sum, found
}

// runMonitoredPair runs a leader and its follower configured as the
// monitoring stack runs them (keys.json, a backup directory, traces sent
// over OTLP), plus a rate-limited key that expires, so every family has
// series. It writes, backs up and reads back through the follower, and
// returns both servers' scrapes, read with the stack's scrape key.
func runMonitoredPair(t *testing.T, scrapeKey string) []promSeries {
	t.Helper()
	const (
		admin   = "monitoring-admin-token-0123"
		limited = "monitoring-limited-key-0123"
	)
	exported := make(chan struct{}, 1)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.URL.Path != "/v1/traces" {
			http.NotFound(w, r)
			return
		}
		select {
		case exported <- struct{}{}:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	defer collector.Close()

	// keys.json as the stack mounts it, plus a key that is rate limited
	// and expires in a month.
	var keys map[string][]map[string]any
	if err := json.Unmarshal(monitoringFile(t, "keys.json"), &keys); err != nil {
		t.Fatal(err)
	}
	keys["keys"] = append(keys["keys"], map[string]any{"id": "partner", "secret": limited, "permissions": []string{"read", "write"},
		"expires_at": time.Now().Add(30 * 24 * time.Hour).UTC().Format(time.RFC3339), "rate_limit": map[string]any{"per_second": 1000}})
	keyFile := filepath.Join(t.TempDir(), "keys.json")
	b, _ := json.Marshal(keys)
	if err := os.WriteFile(keyFile, b, 0o600); err != nil {
		t.Fatal(err)
	}
	common := []string{"LEDGERD_KEY_FILE=" + keyFile, "LEDGERD_ADMIN_TOKEN=" + admin,
		"LEDGERD_OTLP_ENDPOINT=" + collector.URL + "/v1/traces", "LEDGERD_TRACE_SAMPLE=1"}
	leader := spawn(t, t.TempDir(), append(common, "LEDGERD_BACKUP_DIR="+t.TempDir())...)
	defer leader.stop(t)
	follower := spawn(t, t.TempDir(), append(common, "LEDGERD_FOLLOW="+leader.base, "LEDGERD_FOLLOW_KEY="+key, "LEDGERD_FOLLOW_POLL=5ms")...)
	defer follower.stop(t)

	do := func(base, method, path, body, bearer string, want int) string {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+bearer)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %s, want %d", method, path, resp.StatusCode, got, want)
		}
		return string(got)
	}
	do(leader.base, "POST", "/v1/accounts", `{"id":"bank","currency":"USD","normal_balance":"debit"}`, key, 201)
	do(leader.base, "POST", "/v1/accounts", `{"id":"alice","currency":"USD","normal_balance":"credit"}`, key, 201)
	for i := 0; i < 40; i++ {
		do(leader.base, "POST", "/v1/transfers", fmt.Sprintf(`{"currency":"USD","postings":[
			{"account":"bank","direction":"debit","amount":%d},{"account":"alice","direction":"credit","amount":%[1]d}]}`, i+1), limited, 201)
	}
	_, _, seq := callSeq(t, "POST", leader.base+"/v1/accounts", `{"id":"carol","currency":"USD","normal_balance":"credit"}`)
	do(follower.base, "GET", fmt.Sprintf("/v1/accounts/carol?min_seq=%d", seq), "", key, 200)
	do(leader.base, "POST", "/v1/admin/backup", `{}`, admin, 201)
	waitFor(t, leader.base, follower.base)

	// The exporter sends its first batch within its flush interval.
	select {
	case <-exported:
	case <-time.After(30 * time.Second):
		t.Fatal("no spans reached the collector")
	}

	var all []promSeries
	for _, p := range []*proc{leader, follower} {
		// Prometheus asks for OpenMetrics; both formats name the same series.
		text := scrapeMetrics(t, p.base, scrapeKey, false)
		om := scrapeMetrics(t, p.base, scrapeKey, true)
		names := func(ss []promSeries) []string {
			var out []string
			for _, s := range ss {
				if !strings.HasPrefix(s.name, "process_") && !strings.HasPrefix(s.name, "go_") {
					out = append(out, s.name)
				}
			}
			slices.Sort(out)
			return slices.Compact(out)
		}
		if a, b := names(text), names(om); !slices.Equal(a, b) {
			t.Errorf("%s: the text and OpenMetrics scrapes name different series:\n%v\n%v", p.base, a, b)
		}
		all = append(all, text...)
	}
	lead := scrapeMetrics(t, leader.base, scrapeKey, false)
	fol := scrapeMetrics(t, follower.base, scrapeKey, false)
	for _, c := range []struct {
		series []promSeries
		name   string
		labels map[string]string
		min    float64
	}{
		{lead, "ledgerd_backups_total", map[string]string{"result": "ok"}, 1},
		{lead, "ledgerd_commands_total", map[string]string{"result": "committed"}, 43},
		{lead, "ledgerd_rate_limit_requests_total", map[string]string{"key": "partner", "result": "allowed"}, 40},
		{lead, "ledgerd_api_key_expiry_timestamp_seconds", map[string]string{"key": "partner"}, float64(time.Now().Unix())},
		{lead, "ledgerd_write_stage_seconds_count", map[string]string{"stage": "fsync"}, 40},
		{fol, "ledgerd_read_waits_total", nil, 0},
		{fol, "ledgerd_follower_records_applied_total", nil, 43},
		{lead, "process_start_time_seconds", nil, float64(time.Now().Add(-time.Hour).Unix())},
		{fol, "go_goroutines", nil, 1},
	} {
		if v, ok := value(c.series, c.name, c.labels); !ok || v < c.min {
			t.Errorf("%s%v = %v (%v), want at least %v", c.name, c.labels, v, ok, c.min)
		}
	}
	if v, _ := value(lead, "ledgerd_follower_lag_seconds", nil); v != 0 {
		t.Error("the leader exposes follower lag")
	}
	if _, ok := value(fol, "ledgerd_follower_lag_seconds", nil); !ok {
		t.Error("the follower exposes no lag")
	}
	return all
}
