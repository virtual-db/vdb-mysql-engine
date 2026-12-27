package source

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRecordEventPayload(t *testing.T) {
	got := Record{ConnID: 3, Digest: "d", Shape: "s", Schema: "db", Table: "t", Duration: 1500 * time.Microsecond, Rows: 2, Bytes: 9}.EventPayload()
	want := map[string]any{"ConnectionID": uint64(3), "Digest": "d", "Shape": "s", "Table": "db.t",
		"DurationUs": int64(1500), "Rows": int64(2), "Bytes": int64(9), "Error": ""}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("payload %v, want %v", got, want)
	}
}

func TestRecordJSONDurationIsMicroseconds(t *testing.T) {
	b, err := json.Marshal(Record{Duration: 1500 * time.Microsecond})
	if err != nil || !strings.Contains(string(b), `"duration_us":1500`) {
		t.Fatal(string(b), err)
	}
}
