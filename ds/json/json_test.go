package json

import (
	"encoding/json"
	"testing"
)

func TestSetGet(t *testing.T) {
	j := New()
	err := j.Set("$", []byte(`{"name":"test","age":30}`))
	if err != nil {
		t.Fatal(err)
	}

	b, err := j.Get("$")
	if err != nil {
		t.Fatal(err)
	}
	// Returns raw bytes exactly as stored (not re-marshaled)
	if !json.Valid(b) {
		t.Errorf("invalid JSON: %s", b)
	}

	b, err = j.Get("$.name")
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"test"` {
		t.Errorf("unexpected name: %s", b)
	}
}

func TestType(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"name":"x","arr":[1,2],"flag":true}`))

	typ, err := j.Type("$.name")
	if err != nil || typ != "string" {
		t.Errorf("expected string, got %s err=%v", typ, err)
	}
	typ, _ = j.Type("$.arr")
	if typ != "array" {
		t.Errorf("expected array, got %s", typ)
	}
	typ, _ = j.Type("$")
	if typ != "object" {
		t.Errorf("expected object, got %s", typ)
	}
}

func TestDel(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"a":1,"b":2}`))

	n, err := j.Del("$.a")
	if err != nil || n != 1 {
		t.Fatalf("expected 1, got %d err=%v", n, err)
	}
	_, err = j.Get("$.a")
	if err == nil {
		t.Error("expected error for deleted key")
	}
	b, _ := j.Get("$.b")
	if string(b) != "2" {
		t.Errorf("b should remain: %s", b)
	}
}

func TestNestedPath(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"user":{"name":"alice","addr":{"city":"NYC"}}}`))

	b, err := j.Get("$.user.addr.city")
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"NYC"` {
		t.Errorf("expected NYC, got %s", b)
	}
}

func TestArrayIndex(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"items":["a","b","c"]}`))

	b, err := j.Get("$.items[0]")
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"a"` {
		t.Errorf("expected a, got %s", b)
	}

	b, err = j.Get("$.items[2]")
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"c"` {
		t.Errorf("expected c, got %s", b)
	}
}

func TestEmptyDoc(t *testing.T) {
	j := New()
	_, err := j.Get("$")
	if err == nil {
		t.Error("expected error for never-set doc")
	}
	_, err = j.Type("$")
	if err == nil {
		t.Error("expected error for type on never-set doc")
	}
}

func TestSetSubPath(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{}`))
	j.Set("$.foo", []byte(`"bar"`))

	b, _ := j.Get("$.foo")
	if string(b) != `"bar"` {
		t.Errorf("expected bar, got %s", b)
	}
}

func TestNullRoundTrip(t *testing.T) {
	j := New()
	j.Set("$", []byte(`null`))
	b, err := j.Get("$")
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "null" {
		t.Errorf("expected null, got %s", b)
	}
	typ, _ := j.Type("$")
	if typ != "null" {
		t.Errorf("expected null type, got %s", typ)
	}
}

func TestRootDel(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"x":1}`))
	n, _ := j.Del("$")
	if n != 1 {
		t.Errorf("expected 1, got %d", n)
	}
	_, err := j.Get("$")
	if err == nil {
		t.Error("expected error after root delete")
	}
}

func TestGrep(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"users":[{"name":"alice","email":"alice@test.com"},{"name":"bob","email":"bob@example.com"},{"name":"charlie","email":"charlie@test.com"}]}`))

	matches, err := j.Grep(`@test.com`)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 2 {
		t.Fatalf("expected 2 matches, got %d", len(matches))
	}
	if matches[0].Path != "$.users[0].email" {
		t.Errorf("expected $.users[0].email, got %s", matches[0].Path)
	}
	if matches[1].Path != "$.users[2].email" {
		t.Errorf("expected $.users[2].email, got %s", matches[1].Path)
	}
}

func TestGrepNoMatch(t *testing.T) {
	j := New()
	j.Set("$", []byte(`{"a":"hello"}`))
	matches, _ := j.Grep("NOTFOUND")
	if len(matches) != 0 {
		t.Errorf("expected 0 matches, got %d", len(matches))
	}
}
