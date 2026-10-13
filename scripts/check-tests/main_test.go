package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRejectMissingSkippedAndFailedIntegration(t *testing.T) {
	for _, stream := range []string{"", `{"Action":"pass","Test":"TestUnit"}`, `{"Action":"skip","Test":"TestPostgresUnavailable"}`, `{"Action":"fail","Package":"conveyor"}`, `bad json`} {
		if err := check(strings.NewReader(stream), &bytes.Buffer{}); err == nil {
			t.Fatalf("accepted %q", stream)
		}
	}
	if err := check(strings.NewReader("{\"Action\":\"skip\",\"Package\":\"example-with-no-tests\"}\n"+`{"Action":"pass","Test":"TestPostgresIntegration"}`), &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
}
