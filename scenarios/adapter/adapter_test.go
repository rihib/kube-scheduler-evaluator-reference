package adapter

import "testing"

func TestKey_JoinsTheKindAndTheNumberWithAHash(t *testing.T) {
	if got, want := Key("gpu", 3), "gpu#3"; got != want {
		t.Errorf("Key(gpu, 3) = %q, want %q", got, want)
	}
}

func TestParseKey_ReadsBackTheKindAndTheNumberOfAKey(t *testing.T) {
	kind, index, ok := ParseKey("fpga#12")
	if !ok || kind != "fpga" || index != 12 {
		t.Errorf("ParseKey(fpga#12) = %q, %d, %v, want fpga, 12, true", kind, index, ok)
	}
}

func TestParseKey_RefusesWhatIsNotAKey(t *testing.T) {
	for _, name := range []string{"cpu", "gpu-0", "gpu#", "#0", "gpu#x", "gpu#-1", "gpu#01", "gpu#0#1"} {
		if kind, index, ok := ParseKey(name); ok {
			t.Errorf("ParseKey(%q) = %q, %d, true, want it refused", name, kind, index)
		}
	}
}
