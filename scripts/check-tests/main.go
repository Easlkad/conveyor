// Command check-tests rejects skipped or failed tests and requires actual
// Postgres integration passes in a go test -json stream.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

type event struct{ Action, Package, Test string }

func main() {
	if err := check(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func check(input io.Reader, output io.Writer) error {
	decoder := json.NewDecoder(input)
	passed, postgres := 0, 0
	for {
		var e event
		err := decoder.Decode(&e)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		// Go emits package-level skip events for commands with no test files.
		// Only actual skipped tests are failures; all package failures still fail.
		if (e.Action == "skip" && e.Test != "") || e.Action == "fail" {
			return fmt.Errorf("test %s: %s %s", e.Action, e.Package, e.Test)
		}
		if e.Action == "pass" && e.Test != "" {
			passed++
			if strings.HasPrefix(e.Test, "TestPostgres") {
				postgres++
			}
		}
	}
	if postgres == 0 {
		return fmt.Errorf("no Postgres integration test passed")
	}
	_, err := fmt.Fprintf(output, "PASS %d tests/examples; %d Postgres integration tests; zero skips\n", passed, postgres)
	return err
}
