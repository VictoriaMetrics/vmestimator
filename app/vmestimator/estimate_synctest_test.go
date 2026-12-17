//go:build synctest

package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/VictoriaMetrics/vmestimator/app/vmestimator/protoparser"
)

func TestCounterModeResets(t *testing.T) {
	// f creates a counter stream at start, inserts 10 series, sleeps and inserts 5 of them again.
	// The estimate stays at 10 if no reset happened in between, and becomes 5 otherwise.
	// The synctest clock starts at 2000-01-01T00:00:00Z, which is aligned to all the intervals below.
	f := func(start, interval, sleep time.Duration, resultExpected int) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			time.Sleep(start)

			e, err := newEstimator(EstimatorConfig{Interval: interval, Buckets: 4, Mode: modeCounter})
			if err != nil {
				t.Fatalf("cannot create estimator: %s", err)
			}
			defer e.stop()

			insert := func(n int) {
				fpBuf := make([]byte, 8)
				var tss []protoparser.TimeSerie
				for i := 0; i < n; i++ {
					binary.LittleEndian.PutUint64(fpBuf, uint64(i))
					tss = append(tss, protoparser.TimeSerie{Fingerprint: hash(fpBuf)})
				}
				e.insertMany(tss)
			}

			insert(10)
			time.Sleep(sleep)
			synctest.Wait()
			insert(5)

			buf := bytes.NewBuffer(nil)
			e.writeMetrics(buf)
			exp := fmt.Sprintf(`cardinality_estimate{interval=%q,filter="",group_by_keys="__global__"} %d`, interval, resultExpected)
			assertMetricsSame(t, fmt.Sprintf("start=%s, interval=%s, sleep=%s", start, interval, sleep), exp, buf.String())
		})
	}

	// 24h counters reset at 00:00 UTC
	f(0, 24*time.Hour, 23*time.Hour+59*time.Minute, 10)
	f(0, 24*time.Hour, 24*time.Hour, 5)

	// every boundary resets the estimate
	f(0, time.Hour, 59*time.Minute, 10)
	f(0, time.Hour, time.Hour, 5)
	f(0, time.Hour, 3*time.Hour+time.Minute, 5)

	// resets are aligned to the Unix epoch, not to the start time:
	// the stream started at 00:03 resets at 00:05, not at 00:08
	f(3*time.Minute, 5*time.Minute, 2*time.Minute-time.Second, 10)
	f(3*time.Minute, 5*time.Minute, 2*time.Minute, 5)
}

func TestGaugeModeRotation(t *testing.T) {
	// f creates a 1h gauge stream with 4 buckets at start, inserts 100 series and sleeps.
	// Every 7.5m one bucket rotates, so a series is gone after the second rotation of its bucket:
	// series inserted before 00:07:30 are gone at 00:37:30, 00:45, 00:52:30 and 01:00 for buckets 0-3.
	// The synctest clock starts at 2000-01-01T00:00:00Z.
	f := func(start, sleep time.Duration, resultExpected int) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			time.Sleep(start)

			e, err := newEstimator(EstimatorConfig{Interval: time.Hour, Buckets: 4})
			if err != nil {
				t.Fatalf("cannot create estimator: %s", err)
			}
			defer e.stop()

			fpBuf := make([]byte, 8)
			var tss []protoparser.TimeSerie
			for i := 0; i < 100; i++ {
				binary.LittleEndian.PutUint64(fpBuf, uint64(i))
				tss = append(tss, protoparser.TimeSerie{Fingerprint: hash(fpBuf)})
			}
			e.insertMany(tss)

			time.Sleep(sleep)
			synctest.Wait()

			buf := bytes.NewBuffer(nil)
			e.writeMetrics(buf)
			exp := fmt.Sprintf(`cardinality_estimate{interval="1h0m0s",filter="",group_by_keys="__global__"} %d`, resultExpected)
			assertMetricsSame(t, fmt.Sprintf("start=%s, sleep=%s", start, sleep), exp, buf.String())
		})
	}

	// all series are kept until the second rotation of the first bucket
	f(0, 37*time.Minute, 100)
	// all series are gone after the second rotation of the last bucket
	f(0, time.Hour, 0)

	// rotations are aligned to the Unix epoch, not to the start time:
	// the stream started at 00:03 drops all the series at 01:00, not at 01:03
	f(3*time.Minute, 34*time.Minute, 100)
	f(3*time.Minute, 57*time.Minute, 0)
}
