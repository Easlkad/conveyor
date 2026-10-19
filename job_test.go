package conveyor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

type testArgs struct {
	Value int `json:"value"`
}

func (testArgs) Kind() string { return "test" }

type badArgs struct{ Value float64 }

func (badArgs) Kind() string { return "bad" }

type emptyArgs struct{}

func (emptyArgs) Kind() string { return "" }

func TestRegistration(t *testing.T) {
	var workers Workers
	var received int
	if err := Register(&workers, func(_ context.Context, j *TypedJob[testArgs]) error { received = j.Args.Value; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err == nil {
		t.Fatal("duplicate allowed")
	}
	if err := Register[emptyArgs](&workers, func(context.Context, *TypedJob[emptyArgs]) error { return nil }); err == nil {
		t.Fatal("empty kind allowed")
	}
	if err := Register[testArgs](nil, func(context.Context, *TypedJob[testArgs]) error { return nil }); err == nil {
		t.Fatal("nil registry allowed")
	}
	if err := Register[testArgs](&workers, nil); err == nil {
		t.Fatal("nil handler allowed")
	}
	handler := workers.handlers["test"]
	if err := handler(context.Background(), &Job{Args: []byte(`{"value":42}`)}); err != nil || received != 42 {
		t.Fatalf("decode: %d %v", received, err)
	}
	if err := handler(context.Background(), &Job{Args: []byte(`{`)}); err == nil {
		t.Fatal("invalid JSON allowed")
	}
}

func TestBackoff(t *testing.T) {
	for _, attempt := range []int{1, 2, 3, 10, 1000} {
		cap := time.Second
		for i := 1; i < attempt && cap < 8*time.Second; i++ {
			cap *= 2
		}
		for i := 0; i < 100; i++ {
			got := backoff(attempt, time.Second, 8*time.Second)
			if got < cap/2 || got > cap {
				t.Fatalf("attempt %d: %v outside [%v,%v]", attempt, got, cap/2, cap)
			}
		}
	}
	got := backoff(1000, time.Duration(math.MaxInt64/2), time.Duration(math.MaxInt64))
	if got < time.Duration(math.MaxInt64/2) {
		t.Fatalf("overflow: %v", got)
	}
}

func TestExecutePanic(t *testing.T) {
	err := execute(context.Background(), func(context.Context, *Job) error { panic("boom") }, &Job{})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("panic: %v", err)
	}
	sentinel := errors.New("failure")
	if !errors.Is(execute(context.Background(), func(context.Context, *Job) error { return sentinel }, &Job{}), sentinel) {
		t.Fatal("handler error lost")
	}
}

func TestArgsValidation(t *testing.T) {
	if _, err := argsKind(nil); err == nil {
		t.Fatal("nil allowed")
	}
	if _, err := marshalArgs(badArgs{Value: math.NaN()}); err == nil {
		t.Fatal("NaN allowed")
	}
}

func TestPermanent(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must stay nil")
	}
	sentinel := errors.New("declined")
	err := fmt.Errorf("charge: %w", Permanent(sentinel))
	if !IsPermanent(err) || !errors.Is(err, sentinel) || err.Error() != "charge: declined" {
		t.Fatalf("wrapped permanent error: %v", err)
	}
	if IsPermanent(sentinel) || IsPermanent(nil) {
		t.Fatal("plain errors are retryable")
	}
}
