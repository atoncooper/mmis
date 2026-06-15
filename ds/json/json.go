// Package json implements a JSON document data type for mcache.
// Stores documents in compressed raw form, parsed on-demand for path operations.
package json

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

const compressThreshold = 512 // compress raw JSON when larger than this

// JSON holds a single JSON document with path-based access.
// Raw bytes are stored compressed to save memory; the parsed tree is cached.
type JSON struct {
	mu         sync.RWMutex
	raw        []byte // raw JSON bytes (may be compressed)
	root       any    // lazily parsed tree (nil if not yet parsed)
	compressed bool   // true if raw is zlib-compressed
	size       int    // uncompressed size (tracked for compression decisions)
}

// New creates an empty JSON document.
func New() *JSON {
	return &JSON{}
}

// Set sets value at path. If path is "$", replaces root.
func (j *JSON) Set(path string, value []byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if path == "$" {
		j.raw = compressIfLarge(value)
		if len(value) >= compressThreshold {
			j.compressed = true
		} else {
			j.compressed = false
		}
		j.size = len(value)
		j.root = nil // invalidate cached parse
		return nil
	}

	// Path operation: parse if needed
	if err := j.ensureParsed(); err != nil {
		return err
	}

	var v any
	if err := json.Unmarshal(value, &v); err != nil {
		return fmt.Errorf("invalid JSON value: %w", err)
	}

	segments, err := parsePath(path)
	if err != nil {
		return err
	}
	j.root = setAt(j.root, segments, v)

	// Re-serialize and compress
	raw, _ := json.Marshal(j.root)
	j.raw = compressIfLarge(raw)
	j.compressed = len(raw) >= compressThreshold
	j.size = len(raw)
	return nil
}

// Get returns the JSON value at path as raw bytes.
func (j *JSON) Get(path string) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()

	if path == "$" {
		if j.raw == nil {
			return nil, fmt.Errorf("path not found")
		}
		return j.decompressLocked()
	}

	if err := j.ensureParsedLocked(); err != nil {
		return nil, err
	}
	segments, err := parsePath(path)
	if err != nil {
		return nil, err
	}
	v, ok := getAt(j.root, segments)
	if !ok {
		return nil, fmt.Errorf("path not found")
	}
	return json.Marshal(v)
}

// Del removes the value at path. Returns 1 if deleted.
func (j *JSON) Del(path string) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if path == "$" {
		if j.raw != nil {
			j.raw = nil
			j.root = nil
			j.compressed = false
			j.size = 0
			return 1, nil
		}
		return 0, nil
	}

	if err := j.ensureParsed(); err != nil {
		return 0, err
	}
	segments, err := parsePath(path)
	if err != nil {
		return 0, err
	}
	var deleted bool
	j.root, deleted = delAt(j.root, segments)
	if deleted {
		raw, _ := json.Marshal(j.root)
		j.raw = compressIfLarge(raw)
		j.compressed = len(raw) >= compressThreshold
		j.size = len(raw)
		return 1, nil
	}
	return 0, nil
}

// Type returns the JSON type at path.
func (j *JSON) Type(path string) (string, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()

	if path == "$" {
		if j.raw == nil {
			return "", fmt.Errorf("path not found")
		}
		if err := j.ensureParsedLocked(); err != nil {
			return "", err
		}
		return jsonType(j.root), nil
	}

	if err := j.ensureParsedLocked(); err != nil {
		return "", err
	}
	segments, err := parsePath(path)
	if err != nil {
		return "", err
	}
	v, ok := getAt(j.root, segments)
	if !ok {
		return "", fmt.Errorf("path not found")
	}
	return jsonType(v), nil
}

// Grep searches all string values in the JSON document matching the regex pattern.
// Returns matching paths and values.
func (j *JSON) Grep(pattern string) ([]GrepMatch, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern: %w", err)
	}

	j.mu.RLock()
	defer j.mu.RUnlock()

	if err := j.ensureParsedLocked(); err != nil {
		return nil, err
	}

	var matches []GrepMatch
	grepWalk(j.root, "$", re, &matches)
	return matches, nil
}

// GrepMatch is a single grep result.
type GrepMatch struct {
	Path  string `json:"path"`
	Value string `json:"value"`
}

func grepWalk(v any, path string, re *regexp.Regexp, matches *[]GrepMatch) {
	switch val := v.(type) {
	case string:
		if re.MatchString(val) {
			*matches = append(*matches, GrepMatch{Path: path, Value: val})
		}
	case map[string]any:
		for k, child := range val {
			grepWalk(child, path+"."+k, re, matches)
		}
	case []any:
		for i, child := range val {
			grepWalk(child, fmt.Sprintf("%s[%d]", path, i), re, matches)
		}
	}
}

// Size returns the uncompressed size of the stored JSON.
func (j *JSON) Size() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.size
}

// Compressed returns the number of compressed bytes stored.
func (j *JSON) Compressed() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.raw)
}

// Serialize returns the raw (potentially compressed) bytes for disk persistence.
func (j *JSON) Serialize() []byte {
	j.mu.RLock()
	defer j.mu.RUnlock()
	out := make([]byte, 1+len(j.raw))
	if j.compressed {
		out[0] = 1
	} else {
		out[0] = 0
	}
	copy(out[1:], j.raw)
	return out
}

// Deserialize restores a JSON document from Serialize output.
func Deserialize(data []byte) *JSON {
	if len(data) < 1 {
		return New()
	}
	j := &JSON{
		raw:        make([]byte, len(data)-1),
		compressed: data[0] == 1,
	}
	copy(j.raw, data[1:])
	if !j.compressed {
		j.size = len(j.raw)
	}
	return j
}

// ── Internal helpers ──────────────────────────────────────────────────────────

func (j *JSON) ensureParsed() error {
	if j.root != nil || j.raw == nil {
		return nil
	}
	raw, err := j.decompressLocked()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, &j.root)
}

func (j *JSON) ensureParsedLocked() error {
	if j.root != nil || j.raw == nil {
		return nil
	}
	raw, err := j.decompressLocked()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, &j.root)
}

func (j *JSON) decompressLocked() ([]byte, error) {
	if !j.compressed {
		return j.raw, nil
	}
	r, err := zlib.NewReader(bytes.NewReader(j.raw))
	if err != nil {
		return nil, fmt.Errorf("decompress: %w", err)
	}
	defer r.Close()
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		return nil, fmt.Errorf("decompress: %w", err)
	}
	return buf.Bytes(), nil
}

func compressIfLarge(raw []byte) []byte {
	if len(raw) < compressThreshold {
		return raw
	}
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	w.Write(raw)
	w.Close()
	if buf.Len() < len(raw) {
		return buf.Bytes()
	}
	return raw // compression didn't help
}

// ── Path parsing (unchanged) ─────────────────────────────────────────────────

type pathSegment struct {
	key   string
	index int
	isArr bool
}

func parsePath(p string) ([]pathSegment, error) {
	if p == "" || p[0] != '$' {
		return nil, fmt.Errorf("path must start with $")
	}
	p = p[1:]
	var segs []pathSegment
	for len(p) > 0 {
		if p[0] == '.' {
			p = p[1:]
			end := strings.IndexAny(p, ".[")
			var key string
			if end < 0 { key = p; p = "" } else { key = p[:end]; p = p[end:] }
			if key == "" { return nil, fmt.Errorf("empty key in path") }
			segs = append(segs, pathSegment{key: key})
		} else if p[0] == '[' {
			end := strings.IndexByte(p, ']')
			if end < 0 { return nil, fmt.Errorf("unclosed bracket in path") }
			idx, err := strconv.Atoi(p[1:end])
			if err != nil { return nil, fmt.Errorf("invalid array index %q", p[1:end]) }
			segs = append(segs, pathSegment{index: idx, isArr: true})
			p = p[end+1:]
		} else {
			return nil, fmt.Errorf("unexpected character %q in path", p[0])
		}
	}
	return segs, nil
}

// ── Tree navigation (unchanged) ──────────────────────────────────────────────

func getAt(root any, segs []pathSegment) (any, bool) {
	cur := root
	for _, s := range segs {
		if s.isArr {
			arr, ok := cur.([]any)
			if !ok || s.index < 0 || s.index >= len(arr) { return nil, false }
			cur = arr[s.index]
		} else {
			obj, ok := cur.(map[string]any)
			if !ok { return nil, false }
			v, found := obj[s.key]
			if !found { return nil, false }
			cur = v
		}
	}
	return cur, true
}

func setAt(root any, segs []pathSegment, value any) any {
	if root == nil { root = buildContainer(segs) }
	cur := root
	for i := 0; i < len(segs)-1; i++ {
		s := segs[i]
		next := segs[i+1]
		if s.isArr {
			arr := cur.([]any)
			if s.index >= len(arr) { return root }
			if arr[s.index] == nil { arr[s.index] = buildNextContainer(next) }
			cur = arr[s.index]
		} else {
			obj := cur.(map[string]any)
			if _, ok := obj[s.key]; !ok { obj[s.key] = buildNextContainer(next) }
			cur = obj[s.key]
		}
	}
	last := segs[len(segs)-1]
	if last.isArr {
		arr := cur.([]any)
		if last.index >= len(arr) { return root }
		arr[last.index] = value
	} else {
		obj := cur.(map[string]any)
		obj[last.key] = value
	}
	return root
}

func buildNextContainer(next pathSegment) any {
	if next.isArr { return make([]any, next.index+1) }
	return make(map[string]any)
}

func buildContainer(segs []pathSegment) any {
	if len(segs) == 0 { return nil }
	if segs[0].isArr { return make([]any, segs[0].index+1) }
	return make(map[string]any)
}

func delAt(root any, segs []pathSegment) (any, bool) {
	if len(segs) == 0 { return nil, false }
	if len(segs) == 1 {
		s := segs[0]
		if s.isArr {
			arr, ok := root.([]any)
			if !ok || s.index < 0 || s.index >= len(arr) { return root, false }
			arr[s.index] = nil; return root, true
		}
		obj, ok := root.(map[string]any)
		if !ok { return root, false }
		if _, found := obj[s.key]; found { delete(obj, s.key); return root, true }
		return root, false
	}
	parent := delNavigate(root, segs[:len(segs)-1])
	if parent == nil { return root, false }
	last := segs[len(segs)-1]
	if last.isArr {
		arr, ok := parent.([]any)
		if !ok || last.index < 0 || last.index >= len(arr) { return root, false }
		arr[last.index] = nil; return root, true
	}
	obj, ok := parent.(map[string]any)
	if !ok { return root, false }
	if _, found := obj[last.key]; found { delete(obj, last.key); return root, true }
	return root, false
}

func delNavigate(cur any, segs []pathSegment) any {
	for _, s := range segs {
		if s.isArr {
			arr, ok := cur.([]any)
			if !ok || s.index < 0 || s.index >= len(arr) { return nil }
			cur = arr[s.index]
		} else {
			obj, ok := cur.(map[string]any)
			if !ok { return nil }
			v, found := obj[s.key]
			if !found { return nil }
			cur = v
		}
	}
	return cur
}

func jsonType(v any) string {
	if v == nil { return "null" }
	switch v.(type) {
	case map[string]any: return "object"
	case []any: return "array"
	case string: return "string"
	case float64, json.Number: return "number"
	case bool: return "boolean"
	default: return "unknown"
	}
}
