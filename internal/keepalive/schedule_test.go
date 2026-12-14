package keepalive

import (
	"testing"
	"time"

	"embyproxy/internal/storage"
)

func at(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, time.Local)
}

func TestShouldRunDailyNeverRun(t *testing.T) {
	now := at(2026, 3, 10, 9, 0)
	rule := storage.KeepaliveRule{EveryDays: 1, At: "08:00"}
	if !ShouldRun(now, rule, storage.KeepaliveRuleState{}) {
		t.Fatal("a never-run rule must be due once its time has passed")
	}
	if ShouldRun(at(2026, 3, 10, 7, 59), rule, storage.KeepaliveRuleState{}) {
		t.Fatal("must not run before At")
	}
}

func TestShouldRunEmptyAtMeansMidnight(t *testing.T) {
	rule := storage.KeepaliveRule{EveryDays: 1}
	if !ShouldRun(at(2026, 3, 10, 0, 0), rule, storage.KeepaliveRuleState{}) {
		t.Fatal("empty At should behave as 00:00")
	}
}

func TestShouldRunDailyDoesNotRepeatWithinTheDay(t *testing.T) {
	rule := storage.KeepaliveRule{EveryDays: 1, At: "08:00"}
	ran := at(2026, 3, 10, 8, 0)
	st := storage.KeepaliveRuleState{LastRunTS: ran.UnixMilli()}

	// The next 30 second tick must not repeat the run.
	if ShouldRun(ran.Add(30*time.Second), rule, st) {
		t.Fatal("rule must not repeat 30 seconds after a successful run")
	}
	if ShouldRun(at(2026, 3, 10, 23, 59), rule, st) {
		t.Fatal("rule must not repeat later the same day")
	}
	if !ShouldRun(at(2026, 3, 11, 8, 0), rule, st) {
		t.Fatal("rule must run again the next day")
	}
}

func TestShouldRunEveryTwoDays(t *testing.T) {
	rule := storage.KeepaliveRule{EveryDays: 2, At: "08:00"}
	ran := at(2026, 3, 10, 8, 5)
	st := storage.KeepaliveRuleState{LastRunTS: ran.UnixMilli()}

	if ShouldRun(at(2026, 3, 10, 20, 0), rule, st) {
		t.Fatal("same day must not run")
	}
	if ShouldRun(at(2026, 3, 11, 9, 0), rule, st) {
		t.Fatal("next day must not run for EveryDays=2")
	}
	if !ShouldRun(at(2026, 3, 12, 8, 10), rule, st) {
		t.Fatal("third day must run for EveryDays=2")
	}
}

func TestShouldRunZeroEveryDaysMeansDaily(t *testing.T) {
	ran := at(2026, 3, 10, 8, 0)
	st := storage.KeepaliveRuleState{LastRunTS: ran.UnixMilli()}
	rule := storage.KeepaliveRule{EveryDays: 0, At: "08:00"}
	if ShouldRun(at(2026, 3, 10, 23, 0), rule, st) {
		t.Fatal("EveryDays=0 must still throttle to once per day")
	}
	if !ShouldRun(at(2026, 3, 11, 8, 30), rule, st) {
		t.Fatal("EveryDays=0 must run the next day")
	}
}

func TestShouldRunFutureTimestampIsNotDue(t *testing.T) {
	now := at(2026, 3, 10, 9, 0)
	st := storage.KeepaliveRuleState{LastRunTS: now.Add(48 * time.Hour).UnixMilli()}
	if ShouldRun(now, storage.KeepaliveRule{EveryDays: 1}, st) {
		t.Fatal("a lastRun in the future must not trigger a run")
	}
}

func TestParseAtFallbacks(t *testing.T) {
	cases := []struct {
		in         string
		hour, mins int
	}{
		{"08:30", 8, 30},
		{"8:5", 8, 5},
		{"", 0, 0},
		{"garbage", 0, 0},
		{"99:99", 0, 0},
	}
	for _, c := range cases {
		hour, mins := parseAt(c.in)
		if hour != c.hour || mins != c.mins {
			t.Fatalf("parseAt(%q) = %d:%d, want %d:%d", c.in, hour, mins, c.hour, c.mins)
		}
	}
}

func TestPlaySecondsClamped(t *testing.T) {
	cases := map[int]int{0: 120, 1: 5, 5: 5, 120: 120, 9999: 3600, -3: 120}
	for in, want := range cases {
		if got := playSeconds(storage.KeepaliveRule{PlaySeconds: in}); got != want {
			t.Fatalf("playSeconds(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestPositionTicksCappedByRuntime(t *testing.T) {
	if got := positionTicks(10, 0); got != 10*ticksPerSecond {
		t.Fatalf("uncapped = %d", got)
	}
	if got := positionTicks(10, 5*ticksPerSecond); got != 5*ticksPerSecond {
		t.Fatalf("capped = %d, want %d", got, int64(5*ticksPerSecond))
	}
}

// A failure used to consume the whole EveryDays interval (a 30-day rule stayed
// quiet for a month after one timeout). It must retry inside the next window.
func TestShouldRunRetriesFailedRuleSoon(t *testing.T) {
	rule := storage.KeepaliveRule{EveryDays: 30, At: "03:00", Until: "04:00"}
	failed := at(2026, 3, 10, 3, 0)
	st := storage.KeepaliveRuleState{LastRunTS: failed.UnixMilli(), LastStatus: StatusFailed}

	if ShouldRun(failed.Add(time.Minute), rule, st) {
		t.Fatal("must not hammer a failed rule on the next tick")
	}
	if !ShouldRun(failed.Add(failureRetryInterval+time.Minute), rule, st) {
		t.Fatal("a failed 30-day rule must retry after the backoff")
	} // 03:06, still inside the 03:00-04:00 window
	if ShouldRun(at(2026, 3, 10, 15, 0), rule, st) {
		t.Fatal("retries must stay inside the window")
	}
	// A successful run still honours the full interval.
	okState := storage.KeepaliveRuleState{LastRunTS: failed.UnixMilli(), LastStatus: StatusOK}
	if ShouldRun(failed.Add(time.Hour), rule, okState) {
		t.Fatal("a successful run must not repeat inside the interval")
	}
}

func TestShouldRunWindowAcrossMidnight(t *testing.T) {
	rule := storage.KeepaliveRule{EveryDays: 1, At: "23:50", Until: "00:20"}
	for _, tc := range []struct {
		hour, minute int
		want         bool
	}{
		{23, 55, true},
		{0, 10, true},
		{12, 0, false},
		{22, 0, false},
	} {
		got := ShouldRun(at(2026, 3, 10, tc.hour, tc.minute), rule, storage.KeepaliveRuleState{})
		if got != tc.want {
			t.Fatalf("%02d:%02d: ShouldRun = %v, want %v", tc.hour, tc.minute, got, tc.want)
		}
	}
}
