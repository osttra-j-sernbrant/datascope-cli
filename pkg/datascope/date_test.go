package datascope

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDateJSON(t *testing.T) {
	type item struct {
		D Date `json:"date"`
	}

	t.Run("unmarshal valid date", func(t *testing.T) {
		var it item
		if err := json.Unmarshal([]byte(`{"date":"2024-01-15"}`), &it); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		expected := time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)
		if !time.Time(it.D).Equal(expected) {
			t.Errorf("got %v, want %v", time.Time(it.D), expected)
		}
	})

	t.Run("unmarshal null date", func(t *testing.T) {
		var it item
		if err := json.Unmarshal([]byte(`{"date":null}`), &it); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !time.Time(it.D).IsZero() {
			t.Errorf("expected zero time, got %v", it.D)
		}
	})

	t.Run("marshal valid and zero date", func(t *testing.T) {
		it := item{
			D: Date(time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)),
		}
		b, err := json.Marshal(it)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(b) != `{"date":"2024-01-15"}` {
			t.Errorf("unexpected json: %s", string(b))
		}

		itZero := item{D: Date(time.Time{})}
		bZero, err := json.Marshal(itZero)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(bZero) != `{"date":null}` {
			t.Errorf("unexpected json: %s", string(bZero))
		}
	})
}
