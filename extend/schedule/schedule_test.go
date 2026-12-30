package cherrySchedule

import (
	"testing"
	"time"
)

func TestEverySchedule_Next(t *testing.T) {
	prev := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	s := &EverySchedule{Interval: 30 * time.Second}
	got := s.Next(prev)
	want := prev.Add(30 * time.Second)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestEverySchedule_NonPositiveInterval(t *testing.T) {
	prev := time.Now()
	for _, d := range []time.Duration{0, -time.Second} {
		s := &EverySchedule{Interval: d}
		if got := s.Next(prev); !got.IsZero() {
			t.Fatalf("Interval=%v: Next = %v, want zero time", d, got)
		}
	}
}

func TestFixedDateSchedule_HourlyFutureInCurrentHour(t *testing.T) {
	prev := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s := &FixedDateSchedule{Hour: -1, Minute: 10, Second: 30}

	got := s.Next(prev)
	want := time.Date(2026, 1, 2, 3, 10, 30, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestFixedDateSchedule_HourlyRollsToNextHour(t *testing.T) {
	prev := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s := &FixedDateSchedule{Hour: -1, Minute: 2, Second: 0}

	got := s.Next(prev)
	want := time.Date(2026, 1, 2, 4, 2, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestFixedDateSchedule_DailyFutureToday(t *testing.T) {
	prev := time.Date(2026, 1, 2, 3, 4, 5, 0, time.Local)
	s := &FixedDateSchedule{Hour: 5, Minute: 0, Second: 0}

	got := s.Next(prev)
	want := time.Date(2026, 1, 2, 5, 0, 0, 0, time.Local)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestFixedDateSchedule_DailyRollsToNextDay(t *testing.T) {
	prev := time.Date(2026, 1, 2, 6, 0, 0, 0, time.Local)
	s := &FixedDateSchedule{Hour: 5, Minute: 0, Second: 0}

	got := s.Next(prev)
	want := time.Date(2026, 1, 3, 5, 0, 0, 0, time.Local)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestFixedDateSchedule_ExactMatchRollsForward(t *testing.T) {
	prev := time.Date(2026, 1, 2, 5, 0, 0, 0, time.Local)
	s := &FixedDateSchedule{Hour: 5, Minute: 0, Second: 0}

	got := s.Next(prev)
	want := time.Date(2026, 1, 3, 5, 0, 0, 0, time.Local)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}
