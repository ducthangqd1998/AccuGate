package metrics

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

// ParseBatch parses scalar input with a single counter policy.
func ParseBatch(r io.Reader, limits Limits, allowDelta bool) ([]Family, int, error) {
	body, err := io.ReadAll(r)
	if err != nil {
		return nil, 0, err
	}
	return ParsePush(body, limits, Policies{Default: Policy{CounterDelta: allowDelta}})
}

var testLimits = Limits{MaxSamples: 8, MaxLabelsPerSeries: 3, MaxLabelValueBytes: 12, MaxNameBytes: 40, MaxHelpBytes: 64}

func TestParseAndExposeScalarBatch(t *testing.T) {
	t.Parallel()
	text := "# HELP requests_total Requests in this run.\n# TYPE requests_total counter\n" +
		"requests_total{z=\"2\",unused=\"\",a=\"1\"} 5\n" +
		"# TYPE queue_depth gauge\nqueue_depth -2\n"
	batch, count, err := ParseBatch(strings.NewReader(text), testLimits, true)
	if err != nil || count != 2 {
		t.Fatalf("parse count = %d, error = %v", count, err)
	}
	var output bytes.Buffer
	if err := WriteText(&output, batch); err != nil {
		t.Fatal(err)
	}
	want := "# TYPE queue_depth gauge\nqueue_depth -2\n" +
		"# HELP requests_total Requests in this run.\n# TYPE requests_total counter\nrequests_total{a=\"1\",z=\"2\"} 5\n"
	if output.String() != want {
		t.Fatalf("exposition = %q, want %q", output.String(), want)
	}
}

func TestRejectedInput(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		input string
		delta bool
	}{
		{"empty", "# comment\n", true},
		{"missing type", "m 1\n", true},
		{"histogram", "# TYPE h histogram\nh_bucket{le=\"+Inf\"} 1\nh_count 1\nh_sum 0\n", true},
		{"timestamp", "# TYPE m gauge\nm 1 10\n", true},
		{"negative counter", "# TYPE m counter\nm -1\n", true},
		{"counter disabled", "# TYPE m counter\nm 1\n", false},
		{"NaN", "# TYPE m gauge\nm NaN\n", true},
		{"infinity", "# TYPE m gauge\nm +Inf\n", true},
		{"duplicate label", "# TYPE m gauge\nm{a=\"1\",a=\"2\"} 1\n", true},
		{"reserved label", "# TYPE m gauge\nm{__hidden=\"1\"} 2\n", true},
		{"reordered series", "# TYPE m gauge\nm{a=\"1\",b=\"2\"} 1\nm{b=\"2\",a=\"1\"} 2\n", true},
		{"empty equals absent", "# TYPE m gauge\nm{a=\"\"} 1\nm 2\n", true},
		{"label value limit", "# TYPE m gauge\nm{a=\"1234567890123\"} 1\n", true},
		{"label count limit", "# TYPE m gauge\nm{a=\"\",b=\"\",c=\"\",d=\"\"} 1\n", true},
		{"sample limit", "# TYPE m gauge\n" + strings.Repeat("m 1\n", testLimits.MaxSamples+1), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			batch, _, err := ParseBatch(strings.NewReader(tt.input), testLimits, tt.delta)
			if err == nil || batch != nil {
				t.Fatalf("got batch %v and error %v", batch, err)
			}
		})
	}
}

func FuzzParseScalarBatch(f *testing.F) {
	f.Add([]byte("# TYPE m counter\nm 5\n"))
	f.Add([]byte("# TYPE m gauge\nm{a=\"\",q=\"\\n\"} -2\n"))
	f.Add([]byte("# TYPE h histogram\nh_bucket{le=\"+Inf\"} 1\nh_count 1\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		batch, _, err := ParseBatch(bytes.NewReader(data), testLimits, true)
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		if err := WriteText(&encoded, batch); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ParseBatch(&encoded, testLimits, true); err != nil {
			t.Fatalf("failed to parse own exposition: %v", err)
		}
	})
}
