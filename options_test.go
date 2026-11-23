package viakite

import (
	"testing"
	"time"
)

func TestResolve(t *testing.T) {
	o, err := Options{SecretKey: testKey, Project: "prj_01JD8X"}.resolve()
	if err != nil {
		t.Fatal(err)
	}
	if o.Endpoint != "https://us.e."+Domain+"/v1/events" {
		t.Errorf("endpoint = %s, want the key's region on Domain", o.Endpoint)
	}
	if o.FlushAt != 20 || o.FlushInterval != 10*time.Second || o.MaxRetries != 3 || o.Timeout != 10*time.Second ||
		o.MaxQueueSize != 10000 || o.OnError == nil || o.HTTPClient == nil {
		t.Errorf("defaults = %+v", o)
	}
	o, _ = Options{SecretKey: testKey, Project: "prj_1", FlushAt: 500, MaxRetries: -1, Endpoint: "http://localhost:8080/v1/events"}.resolve()
	if o.FlushAt != MaxBatch || o.MaxRetries != 0 || o.Endpoint != "http://localhost:8080/v1/events" {
		t.Errorf("FlushAt %d, MaxRetries %d, Endpoint %s", o.FlushAt, o.MaxRetries, o.Endpoint)
	}
}

func TestResolveRefuses(t *testing.T) {
	for name, o := range map[string]Options{
		"public key":  {SecretKey: "pk_live_us_abc", Project: "prj_1"},
		"no key":      {Project: "prj_1"},
		"key project": {SecretKey: testKey, Project: "pk_live_us_abc"},
		"no project":  {SecretKey: testKey},
	} {
		if _, err := New(o); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestULID(t *testing.T) {
	at := time.UnixMilli(1469918176385)
	if id := newULID(at); len(id) != 26 || id[:10] != "01ARYZ6S41" {
		t.Errorf("ulid = %s, want the time part 01ARYZ6S41", id)
	}
}
