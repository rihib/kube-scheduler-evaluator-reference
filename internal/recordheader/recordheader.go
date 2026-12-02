// Package recordheader gives tests the header line of a transition record.
package recordheader

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// Header is the subset of a record's first line that tests read.
type Header struct {
	Input struct {
		ID     string            `json:"id"`
		Params map[string]string `json:"params"`
	} `json:"input"`
	Scheduler struct {
		Profile string `json:"profile"`
	} `json:"scheduler"`
}

// Read returns the header line of the record file at path.
func Read(t *testing.T, path string) Header {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read record file %s: %v", path, err)
	}
	firstLine := strings.SplitN(string(data), "\n", 2)[0]
	var h Header
	if err := json.Unmarshal([]byte(firstLine), &h); err != nil {
		t.Fatalf("header line of %s is not valid JSON: %v (line: %s)", path, err, firstLine)
	}
	return h
}
