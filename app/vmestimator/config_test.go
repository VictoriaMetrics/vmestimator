package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/VictoriaMetrics/vmestimator/app/vmestimator/protoparser"
)

func TestLoadConfigUniqueIDs(t *testing.T) {
	f := func(cfg string, wantErr bool) {
		t.Helper()

		path := filepath.Join(t.TempDir(), "streams.yaml")
		if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
			t.Fatalf("cannot write config: %s", err)
		}
		_, err := readConfig(path)
		if (err != nil) != wantErr {
			t.Fatalf("unexpected error: got %v; want error: %v", err, wantErr)
		}
	}

	// different group_by
	f(`
streams:
- group_by: [job]
- group_by: [instance]
`, false)

	// different labels
	f(`
streams:
- labels: {a: "1"}
- labels: {a: "2"}
`, false)

	// same id, only non-id fields differ
	f(`
streams:
- group_by: [job]
  group_limit: 10
- group_by: [job]
  group_limit: 20
`, true)

	// same id, group_by order differs
	f(`
streams:
- group_by: [job, instance]
- group_by: [instance, job]
`, true)

	// same id, default interval equals explicit one
	f(`
streams:
- filter: '{job="a"}'
- filter: '{job="a"}'
  interval: 5m
  min_cardinality: 10
`, true)
}

func TestReadConfigMode(t *testing.T) {
	f := func(cfg string, wantErr bool) {
		t.Helper()

		path := filepath.Join(t.TempDir(), "streams.yaml")
		if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
			t.Fatalf("cannot write config: %s", err)
		}
		_, err := readConfig(path)
		if (err != nil) != wantErr {
			t.Fatalf("unexpected error: got %v; want error: %v", err, wantErr)
		}
	}

	// explicit modes
	f(`
streams:
- mode: gauge
- group_by: [job]
  mode: counter
`, false)

	// gauge and counter streams with the same labels, group_by, interval and filter produce identical series
	f(`
streams:
- group_by: [job]
  interval: 24h
- group_by: [job]
  interval: 24h
  mode: counter
`, true)

	// a static label tells gauge and counter streams apart
	f(`
streams:
- group_by: [job]
  interval: 24h
- group_by: [job]
  interval: 24h
  mode: counter
  labels: {mode: counter}
`, false)

	// explicit gauge mode equals the default one
	f(`
streams:
- group_by: [job]
- group_by: [job]
  mode: gauge
`, true)

	// same counter streams
	f(`
streams:
- mode: counter
- mode: counter
  min_cardinality: 10
`, true)

	// unknown mode
	f(`
streams:
- mode: histogram
`, true)

	// churn is not supported in counter mode
	f(`
streams:
- mode: counter
  calculate_churn: true
`, true)

	// negative interval
	f(`
streams:
- interval: -1h
  mode: counter
`, true)

	// mode is not a reserved static label name
	f(`
streams:
- labels: {mode: "a"}
  mode: counter
`, false)
}

func TestEstimatorConfigDefaultMode(t *testing.T) {
	var ec EstimatorConfig
	ec.applyDefaults()
	if ec.Mode != modeGauge {
		t.Fatalf("unexpected default mode; got %q; want %q", ec.Mode, modeGauge)
	}
}

func TestReloadConfig(t *testing.T) {
	t.Cleanup(func() {
		for _, e := range getEstimators() {
			e.stop()
		}
		estimators.Store([]*estimator(nil))
		configReloads.Set(0)
		configReloadErrors.Set(0)
		configSuccess.Set(0)
	})

	f := func(next string, wantSuccess float64, wantReloads, wantEstimators, wantReused int) {
		t.Helper()

		const initial = `
streams:
- interval: 15m
- interval: 15m
  group_by: [job]
`

		path := filepath.Join(t.TempDir(), "streams.yaml")
		writeConfig := func(data string) {
			t.Helper()
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatalf("cannot write config: %s", err)
			}
		}

		// reset estimators to the initial config
		writeConfig(initial)
		cfg, err := readConfig(path)
		if err != nil {
			t.Fatalf("cannot read initial config: %s", err)
		}
		if _, err := loadConfig(cfg, nil); err != nil {
			t.Fatalf("cannot load initial config: %s", err)
		}
		prevEstimators := getEstimators()

		configReloads.Set(0)
		configReloadErrors.Set(0)
		// -1 detects a missing update, since 0 is a valid value.
		configSuccess.Set(-1)

		sighupCh := make(chan os.Signal)
		stopReloader := startConfigReloader(path, cfg, sighupCh, nil)
		writeConfig(next)
		sighupCh <- nil
		// stopReloader waits until the reloader handles the received signal.
		stopReloader()

		if got := configSuccess.Get(); got != wantSuccess {
			t.Fatalf("unexpected vmestimator_config_last_reload_successful; got %v; want %v", got, wantSuccess)
		}
		if got := configReloads.Get(); got != uint64(wantReloads) {
			t.Fatalf("unexpected vmestimator_config_reloads_total; got %d; want %d", got, wantReloads)
		}
		wantReloadErrors := uint64(0)
		if wantSuccess == 0 {
			wantReloadErrors = 1
		}
		if got := configReloadErrors.Get(); got != wantReloadErrors {
			t.Fatalf("unexpected vmestimator_config_reloads_errors_total; got %d; want %d", got, wantReloadErrors)
		}

		es := getEstimators()
		if len(es) != wantEstimators {
			t.Fatalf("unexpected number of estimators; got %d; want %d", len(es), wantEstimators)
		}
		active := make(map[*estimator]bool, len(es))
		for _, e := range es {
			active[e] = true
		}
		isStopped := func(e *estimator) bool {
			select {
			case <-e.stopCh:
				return true
			default:
				return false
			}
		}
		reused := 0
		for _, e := range prevEstimators {
			stopped := isStopped(e)
			if active[e] {
				reused++
				if stopped {
					t.Fatalf("reused estimator %q must not be stopped", e.id)
				}
			} else if !stopped {
				t.Fatalf("removed estimator %q must be stopped", e.id)
			}
		}
		if reused != wantReused {
			t.Fatalf("unexpected number of reused estimators; got %d; want %d", reused, wantReused)
		}
	}

	// unchanged config
	f(`
streams:
- interval: 15m
- interval: 15m
  group_by: [job]
`, 1, 0, 2, 2)

	// invalid config keeps previous estimators
	f(`
streams:
- interval: 15m
  hll_precision: 99
`, 0, 0, 2, 2)

	// estimator creation failure keeps previous estimators
	f(`
streams:
- interval: 15m
- interval: 15m
  group_by: [job]
- interval: 15m
  group_by: [instance]
- interval: 15m
  filter: '{job='
`, 0, 0, 2, 2)

	// added stream
	f(`
streams:
- interval: 15m
- interval: 15m
  group_by: [job]
- interval: 15m
  group_by: [instance]
`, 1, 1, 3, 2)

	// removed stream
	f(`
streams:
- interval: 15m
`, 1, 1, 1, 1)

	// reordered streams
	f(`
streams:
- interval: 15m
  group_by: [job]
- interval: 15m
`, 1, 0, 2, 2)

	// changed stream settings re-create the estimator
	f(`
streams:
- interval: 15m
  group_limit: 20
- interval: 15m
  group_by: [job]
`, 1, 1, 2, 1)

	// empty labels are equal to missing labels
	f(`
streams:
- interval: 15m
  labels: {}
- interval: 15m
  group_by: [job]
`, 1, 0, 2, 2)
}

func TestCompiledFilterMatch(t *testing.T) {
	labels := func(pairs ...string) []protoparser.Label {
		ls := make([]protoparser.Label, 0, len(pairs)/2)
		for i := 0; i < len(pairs); i += 2 {
			ls = append(ls, protoparser.Label{Name: pairs[i], Value: pairs[i+1]})
		}
		return ls
	}

	f := func(filter string, ls []protoparser.Label, want bool) {
		t.Helper()
		cf, err := compileFilters(filter)
		if err != nil {
			t.Fatalf("compileFilters(%q): %v", filter, err)
		}
		if got := cf.match(ls); got != want {
			t.Fatalf("matchesFilters(%q): expected %v, got %v", filter, want, got)
		}
	}

	// fast path: no filters always match
	f("", labels(), true)
	f("", labels("job", "foo"), true)

	// equality
	f(`{job="foo"}`, labels("job", "foo"), true)
	f(`{job="foo"}`, labels("job", "bar"), false)
	// absent label has empty value
	f(`{job="foo"}`, labels("env", "prod"), false)
	f(`{job=""}`, labels("env", "prod"), true)

	// negative equality
	f(`{job!="foo"}`, labels("job", "bar"), true)
	f(`{job!="foo"}`, labels("job", "foo"), false)
	// absent label (empty) does not equal "foo" → matches negation
	f(`{job!="foo"}`, labels("env", "prod"), true)
	// absent label (empty) equals "" → negation fails
	f(`{job!=""}`, labels("env", "prod"), false)

	// regexp
	f(`{job=~"api|worker"}`, labels("job", "api"), true)
	f(`{job=~"api|worker"}`, labels("job", "worker"), true)
	f(`{job=~"api|worker"}`, labels("job", "db"), false)
	// partial match is not allowed (anchored)
	f(`{job=~"api"}`, labels("job", "api-v2"), false)

	// negative regexp
	f(`{job!~"api|worker"}`, labels("job", "db"), true)
	f(`{job!~"api|worker"}`, labels("job", "api"), false)
	// absent label has empty value; empty does not match "api|worker" → negation passes
	f(`{job!~"api|worker"}`, labels("env", "prod"), true)

	// multiple filters: all must match
	f(`{job="api",env="prod"}`, labels("job", "api", "env", "prod"), true)
	f(`{job="api",env="prod"}`, labels("job", "api", "env", "dev"), false)
	f(`{job="api",env!~"dev|staging"}`, labels("job", "api", "env", "prod"), true)
	f(`{job="api",env!~"dev|staging"}`, labels("job", "api", "env", "dev"), false)
}

func TestCompileFilters(t *testing.T) {
	f := func(filter string, wantErr bool, want []labelFilter) {
		t.Helper()
		got, err := compileFilters(filter)
		if wantErr {
			if err == nil {
				t.Fatalf("expected error for filter %q, got nil", filter)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected error for filter %q: %v", filter, err)
		}
		if len(got) != len(want) {
			t.Fatalf("filter %q: expected %d filters, got %d: %+v", filter, len(want), len(got), got)
		}
		for i, gf := range got {
			wf := want[i]
			if gf.label != wf.label || gf.value != wf.value || gf.isNegative != wf.isNegative || gf.isRegexp != wf.isRegexp {
				t.Fatalf("filter %q [%d]: expected %+v, got %+v", filter, i, wf, gf)
			}
			if gf.isRegexp && gf.re == nil {
				t.Fatalf("filter %q [%d]: compiled regexp is nil", filter, i)
			}
		}
	}

	// empty → no filters
	f("", false, nil)
	// equality
	f(`{job="foo"}`, false, []labelFilter{{label: "job", value: "foo"}})
	// negative equality
	f(`{job!="foo"}`, false, []labelFilter{{label: "job", value: "foo", isNegative: true}})
	// regexp
	f(`{job=~"foo|bar"}`, false, []labelFilter{{label: "job", value: "foo|bar", isRegexp: true}})
	// negative regexp
	f(`{job!~"foo|bar"}`, false, []labelFilter{{label: "job", value: "foo|bar", isRegexp: true, isNegative: true}})
	// multiple filters
	f(`{job="api",env!~"dev|staging"}`, false, []labelFilter{
		{label: "job", value: "api"},
		{label: "env", value: "dev|staging", isRegexp: true, isNegative: true},
	})
	// invalid regexp → error
	f(`{job=~"[invalid"}`, true, nil)
	// invalid selector → error
	f(`not valid selector(`, true, nil)
	// OR groups → error
	f(`{job="api"} or {job="worker"}`, true, nil)
}
