// Command oracle records how the Go package internal/server answers a
// list of raw HTTP requests, for src/server/oracle_test.rs to compare the
// Rust port with, byte for byte (status, every header but Date, body).
//
// An internal package cannot be imported from outside its module, so it
// is run from a copy of the Go module (b90cd2c, the last Go release):
//
//	mkdir /tmp/ml-oracle && git archive b90cd2c | tar -x -C /tmp/ml-oracle
//	mkdir /tmp/ml-oracle/cmd/oracle && cp main.go /tmp/ml-oracle/cmd/oracle/
//	cd /tmp/ml-oracle && go run ./cmd/oracle > src/server/testdata/oracle.json
//
// The fixtures here and in oracle_test.rs must stay the same.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kindlingai/model-loader/internal/catalog"
	"github.com/kindlingai/model-loader/internal/request"
	"github.com/kindlingai/model-loader/internal/server"
	"github.com/kindlingai/model-loader/internal/store"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var t0 = time.Date(2026, 10, 24, 15, 0, 0, 123456000, time.UTC)

// addFile puts content as path of model@revision in st; held marks it
// verified.
func addFile(st *store.Store, model, revision string, files map[string][]byte, held bool) {
	m := &store.Manifest{Model: model, Revision: revision}
	var paths []string
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		m.Files = append(m.Files, store.FileManifest{Path: p, Size: int64(len(files[p]))})
	}
	must(m.BuildSegmentHashes(func(p string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(files[p])), nil
	}))
	must(st.SaveManifest(m))
	for _, fm := range m.Files {
		f, err := st.EnsureFile(model, revision, fm)
		must(err)
		_, err = f.WriteAt(files[fm.Path], 0)
		must(err)
		f.Close()
	}
	if !held {
		return
	}
	rs, err := st.LoadState(m)
	must(err)
	for _, fm := range m.Files {
		fs := rs.FileState(fm)
		for i := range fs.SegmentsDone {
			fs.SegmentsDone[i] = true
		}
		fs.Complete = true
		rs.SetFileState(fs)
	}
	must(st.SaveState(rs))
}

func binary(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7)
	}
	return b
}

type fakeStatus struct{}

func (fakeStatus) Status() server.StatusResponse {
	return server.StatusResponse{
		NodeID: "n1", Roles: []string{"peer"},
		Models: []server.ModelStatus{{
			Model: "m", Revision: "r1", State: server.StateReady, BytesTotal: 32, BytesDone: 32,
			Source: "peer:<nas>&", UpdatedAt: t0,
		}},
		Disk: &server.DiskStatus{BudgetBytes: 1, UsedBytes: 2, EvictableBytes: 3},
	}
}

func (fakeStatus) Cataloged(model, revision string) bool { return model == "m" && revision == "r1" }

type fakeReqs struct{}

func status(name, state string) server.RequestStatus {
	return server.RequestStatus{
		Request: request.Request{
			Name: name, Pieces: catalog.Pieces{Model: "m", Revision: "r1", Include: []string{"*.json"}},
			Priority: 10, Created: t0, Updated: t0,
		},
		State: state, BytesTotal: 100, BytesDone: 50, Dir: "/store/models/m/r1",
	}
}

func (fakeReqs) PutRequest(r request.Request) (server.RequestStatus, error) {
	switch r.Name {
	case "bad":
		return server.RequestStatus{}, fmt.Errorf("%w: no catalog model %s", request.ErrInvalid, r.Model)
	case "fail":
		return server.RequestStatus{}, errors.New("disk full")
	}
	r.Created, r.Updated = t0, t0
	return server.RequestStatus{Request: r, State: server.StatePending, Dir: "/d"}, nil
}

func (fakeReqs) RequestStatus(name string) (server.RequestStatus, bool) {
	if name == "x" {
		return status("x", server.StateDownloading), true
	}
	return server.RequestStatus{}, false
}

func (fakeReqs) WaitRequest(ctx context.Context, name string) (server.RequestStatus, bool) {
	switch name {
	case "ready":
		return status(name, server.StateReady), true
	case "inv":
		st := status(name, server.StateInvalid)
		st.Error = "no file nope"
		return st, true
	case "slow":
		<-ctx.Done()
		return status(name, server.StateDownloading), true
	}
	return server.RequestStatus{}, false
}

func (fakeReqs) DeleteRequest(name string) (bool, error) {
	switch name {
	case "x":
		return true, nil
	case "err":
		return false, errors.New("boom")
	}
	return false, nil
}

func (fakeReqs) ListRequests() []server.RequestStatus {
	out := []server.RequestStatus{}
	for i := range 20 {
		out = append(out, status("r"+strconv.Itoa(i), server.StatePending))
	}
	return out
}

func (fakeReqs) CatalogModels() []server.CatalogModel {
	return []server.CatalogModel{
		{Name: "glm", Revision: "main", Source: server.CatalogSource{Type: "huggingface", Repo: "org/glm"}},
		{Name: "small", Revision: "v1", Source: server.CatalogSource{Type: "http", URL: "https://files.example/small/"}},
	}
}

type fakePuller struct{}

func (fakePuller) Manifest(ctx context.Context, model, revision string) (*store.Manifest, error) {
	switch model {
	case "pm":
		return &store.Manifest{Model: model, Revision: revision, Files: []store.FileManifest{{Path: "f", Size: 10, SegmentSize: 4}}}, nil
	case "err":
		return nil, errors.New("origin down")
	}
	return nil, server.ErrNotPullable
}

func (fakePuller) Pull(ctx context.Context, model, revision, path string, start, end int64, checks []store.RangeCheck) error {
	switch {
	case len(checks) > 0:
		return fmt.Errorf("%s: %w", store.FormatChecks(checks), store.ErrCheckFailed)
	case revision == "r3":
		return server.ErrNotPullable
	}
	return fmt.Errorf("origin: %s [%d, %d) priority %d", path, start, end, server.Priority(ctx))
}

type fakeRelay struct{}

func (fakeRelay) RelayedSegments(ctx context.Context, model, revision string) []server.RelayedHolder {
	return []server.RelayedHolder{{NodeID: "nas", Files: map[string]server.FileSegments{"w.bin": {Segments: 12, Held: [][2]int{{0, 12}}}}}}
}

func relayed(status int, body string, kv ...string) *http.Response {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body))}
}

func (fakeRelay) Relay(ctx context.Context, model, revision, path string, r *http.Request) (*http.Response, func(), error) {
	done := func() {}
	switch {
	case path == "relayed.bin":
		return relayed(206, "hello", "Content-Length", "5", "Content-Range", "bytes 0-4/100", "Accept-Ranges", "bytes",
			"X-Segment-SHA256", "abc", "X-Segment-Trust", "origin", "X-Other", "dropped"), done, nil
	case path == "ct.bin":
		return relayed(200, "\x00\x01", "Content-Type", "application/x-test", "Content-Length", "2"), done, nil
	case path == "check.bin":
		return nil, nil, fmt.Errorf("peer p: %w", store.ErrCheckFailed)
	case path == "fail.bin":
		return nil, nil, errors.New("peer p: boom")
	case model == "nomf" || path == "a.bin":
		return relayed(200, "relayed "+r.Header.Get("Range")+" "+r.Header.Get(server.HeaderPriority)), done, nil
	}
	return nil, nil, server.ErrNotRelayed
}

// Case is one request.
type Case struct {
	API     string            `json:"api"` // lan, pull, relay or local
	Method  string            `json:"method"`
	Target  string            `json:"target"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

// Result is how Go answered it.
type Result struct {
	Case
	Status  int      `json:"status"`
	Header  []string `json:"header"` // "Name: value", sorted, Date left out
	Chunked bool     `json:"chunked"`
	Resp    string   `json:"resp"` // base64 of the body, de-chunked
}

func roundTrip(addr string, c Case) Result {
	conn, err := net.Dial("tcp", addr)
	must(err)
	defer conn.Close()
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\nHost: test\r\nConnection: close\r\n", c.Method, c.Target)
	keys := make([]string, 0, len(c.Headers))
	for k := range c.Headers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "%s: %s\r\n", k, c.Headers[k])
	}
	if c.Body != "" || c.Method == "PUT" {
		fmt.Fprintf(&b, "Content-Length: %d\r\n", len(c.Body))
	}
	b.WriteString("\r\n")
	b.WriteString(c.Body)
	_, err = conn.Write([]byte(b.String()))
	must(err)
	raw, err := io.ReadAll(conn)
	must(err)
	head, body, ok := bytes.Cut(raw, []byte("\r\n\r\n"))
	if !ok {
		panic("no end of headers: " + string(raw))
	}
	lines := strings.Split(string(head), "\r\n")
	st, err := strconv.Atoi(strings.Fields(lines[0])[1])
	must(err)
	r := Result{Case: c, Status: st, Header: []string{}}
	for _, l := range lines[1:] {
		if strings.HasPrefix(l, "Date:") {
			continue
		}
		if l == "Transfer-Encoding: chunked" {
			r.Chunked = true
		}
		r.Header = append(r.Header, l)
	}
	sort.Strings(r.Header)
	if r.Chunked {
		var out []byte
		br := bufio.NewReader(bytes.NewReader(body))
		for {
			line, err := br.ReadString('\n')
			must(err)
			n, err := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
			must(err)
			if n == 0 {
				break
			}
			chunk := make([]byte, n+2)
			_, err = io.ReadFull(br, chunk)
			must(err)
			out = append(out, chunk[:n]...)
		}
		body = out
	}
	r.Resp = base64.StdEncoding.EncodeToString(body)
	return r
}

func serve(h http.Handler) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	go http.Serve(ln, h)
	return ln.Addr().String()
}

func main() {
	store.ChunkSize = 1
	dir, err := os.MkdirTemp("", "oracle-*")
	must(err)
	defer os.RemoveAll(dir)
	st, err := store.Open(dir)
	must(err)
	text := []byte("hello world, this is a test file")
	addFile(st, "m", "r1", map[string][]byte{"a.txt": text, "d/b.bin": binary(3000), "e.json": []byte("{\"a\": 1}\n")}, true)
	addFile(st, "m", "rev/x", map[string][]byte{"a.txt": text}, true)
	addFile(st, "m", "r2", map[string][]byte{"a.bin": []byte("0123456789")}, false)
	addFile(st, "m", "r3", map[string][]byte{"a.bin": []byte("0123456789")}, false)

	lan := serve(server.New(st, fakeStatus{}))
	local := serve(server.WithToken(server.NewLocal(fakeReqs{}), "tok"))
	ps := server.New(st, fakeStatus{})
	ps.SetPuller(fakePuller{})
	pull := serve(ps)
	rs := server.New(st, fakeStatus{})
	rs.SetRelayer(fakeRelay{})
	relay := serve(rs)

	auth := map[string]string{"Authorization": "Bearer tok"}
	with := func(h map[string]string, kv ...string) map[string]string {
		out := map[string]string{}
		for k, v := range h {
			out[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = kv[i+1]
		}
		return out
	}
	rng := func(v string) map[string]string { return map[string]string{"Range": v} }
	var cases []Case
	for _, c := range []struct {
		m, t string
		h    map[string]string
	}{
		{"GET", "/status", nil},
		{"HEAD", "/status", nil},
		{"POST", "/status", nil},
		{"GET", "/status/", nil},
		{"GET", "/statu%73", nil},
		{"GET", "/status?x=1", nil},
		{"GET", "/", nil},
		{"GET", "/nope", nil},
		{"GET", "/manifest/m/r1", nil},
		{"HEAD", "/manifest/m/r1", nil},
		{"DELETE", "/manifest/m/r1", nil},
		{"GET", "/manifest/m", nil},
		{"GET", "/manifest/m/", nil},
		{"GET", "/manifest/m/r1/", nil},
		{"GET", "/manifest//m/r1", nil},
		{"GET", "/manifest/m/./r1?x=1&y=%20", nil},
		{"GET", "/manifest/a/../m/r1", nil},
		{"POST", "/manifest//m/r1", nil},
		{"GET", "/manifest/m/rev%2Fx", nil},
		{"GET", "/manifest/m/rev%2fx", nil},
		{"GET", "/manifest/m/rev/x", nil},
		{"GET", "/manifest/nope/nope", nil},
		{"GET", "/manifest/%6D/r1", nil},
		{"GET", "/blob/m/r1/a.txt", nil},
		{"HEAD", "/blob/m/r1/a.txt", nil},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=0-4")},
		{"HEAD", "/blob/m/r1/a.txt", rng("bytes=0-4")},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=-5")},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=5-")},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=10-1000")},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=100-")},
		{"GET", "/blob/m/r1/a.txt", rng("bytes=0-1,3-4")},
		{"GET", "/blob/m/r1/a.txt", rng("items=0-1")},
		{"HEAD", "/blob/m/r1/a.txt", rng("bytes=100-")},
		{"GET", "/blob/m/r1/a.txt", map[string]string{"X-Range-XXH64": "zzz"}},
		{"GET", "/blob/m/r1/a.txt", map[string]string{"X-Range-XXH64": "0+5=0000000000000000"}},
		{"GET", "/blob/m/r1/d/b.bin", nil},
		{"GET", "/blob/m/r1/d%2Fb.bin", nil},
		{"GET", "/blob/m/r1/d/b.bin", rng("bytes=1000-2999")},
		{"GET", "/blob/m/r1/e.json", nil},
		{"GET", "/blob/m/r1/nope", nil},
		{"GET", "/blob/m/r1", nil},
		{"HEAD", "/blob/m/r1", nil},
		{"GET", "/blob/m/r1?q=1", nil},
		{"GET", "/blob/m/r1/", nil},
		{"GET", "/blob/m/rev%2Fx/a.txt", nil},
		{"PUT", "/blob/m/r1/a.txt", nil},
		{"GET", "/blob/m/r2/a.bin", nil},
		{"HEAD", "/blob/m/r2/a.bin", nil},
		{"GET", "/blob/m/r2/a.bin", rng("bytes=0-1")},
		{"GET", "/blob/m/nope/a.bin", nil},
		{"GET", "/blob/m/r1/./a.txt", nil},
		{"GET", "/blob/m/r1/%2E%2E/r1/a.txt", nil},
		{"GET", "/segments/m/r1", nil},
		{"GET", "/segments/m/r1?bits=1", nil},
		{"GET", "/segments/m/r2", nil},
		{"GET", "/segments/m/nope", nil},
		{"GET", "/segments/m/rev%2Fx", nil},
		{"POST", "/segments/m/r1", nil},
		{"GET", "/caf%C3%A9", nil},
		{"GET", "/manifest/caf\xc3\xa9/x", nil},
		{"GET", "/a//b/../é", nil},
	} {
		cases = append(cases, Case{API: "lan", Method: c.m, Target: c.t, Headers: c.h})
	}
	for _, c := range []struct {
		api, m, t string
		h         map[string]string
	}{
		{"pull", "GET", "/manifest/pm/v1", nil},
		{"pull", "GET", "/manifest/err/v1", nil},
		{"pull", "GET", "/manifest/zz/v1", nil},
		{"pull", "GET", "/manifest/m/r1", nil},
		{"pull", "GET", "/blob/m/r2/a.bin", nil},
		{"pull", "GET", "/blob/m/r2/a.bin", map[string]string{"X-Priority": "7", "Range": "bytes=2-"}},
		{"pull", "GET", "/blob/m/r2/a.bin", map[string]string{"X-Priority": "+5"}},
		{"pull", "GET", "/blob/m/r2/a.bin", map[string]string{"X-Priority": "abc"}},
		{"pull", "GET", "/blob/m/r2/a.bin", map[string]string{"X-No-Pull": "1"}},
		{"pull", "GET", "/blob/m/r3/a.bin", nil},
		{"pull", "GET", "/blob/m/r1/a.txt", map[string]string{"X-Range-XXH64": "0+5=00000000000000ff"}},
		{"pull", "GET", "/blob/m/r1/a.txt", map[string]string{"X-Range-XXH64": "0+5=00000000000000ff", "X-No-Pull": "1"}},
		{"pull", "GET", "/blob/m/r1/a.txt", nil},
		{"pull", "GET", "/blob/pm/v1/f", nil},
		{"relay", "GET", "/segments/m/r1", nil},
		{"relay", "GET", "/segments/m/r1", map[string]string{"X-Relayed": "1"}},
		{"relay", "GET", "/segments/zz/v1?bits=1", nil},
		{"relay", "GET", "/blob/m/r1/relayed.bin", nil},
		{"relay", "HEAD", "/blob/m/r1/relayed.bin", nil},
		{"relay", "GET", "/blob/m/r1/relayed.bin", map[string]string{"X-Relayed": "1"}},
		{"relay", "GET", "/blob/m/r1/ct.bin", nil},
		{"relay", "GET", "/blob/m/r1/check.bin", nil},
		{"relay", "GET", "/blob/m/r1/fail.bin", nil},
		{"relay", "HEAD", "/blob/m/r1/fail.bin", nil},
		{"relay", "GET", "/blob/nomf/r/x", map[string]string{"Range": "bytes=1-2", "X-Priority": "3"}},
		{"relay", "GET", "/blob/m/r2/a.bin", nil},
		{"relay", "GET", "/blob/m/r2/a.bin", map[string]string{"X-Relayed": "1"}},
		{"relay", "GET", "/blob/m/r1/a.txt", nil},
		{"relay", "GET", "/blob/m/r1/zz", nil},
		{"relay", "GET", "/blob/m/r1/a.txt", rng("bytes=100-")},
	} {
		cases = append(cases, Case{API: c.api, Method: c.m, Target: c.t, Headers: c.h})
	}
	for _, c := range []struct {
		m, t string
		h    map[string]string
		body string
	}{
		{"GET", "/requests", nil, ""},
		{"GET", "/requests", map[string]string{"Authorization": "Bearer nope"}, ""},
		{"GET", "/requests", map[string]string{"Authorization": "bearer tok"}, ""},
		{"GET", "/requests", auth, ""},
		{"HEAD", "/requests", auth, ""},
		{"POST", "/requests", auth, ""},
		{"GET", "/requests/", auth, ""},
		{"GET", "/requests/a/b", auth, ""},
		{"GET", "/catalog", auth, ""},
		{"GET", "/catalog/", auth, ""},
		{"GET", "/requests/x", auth, ""},
		{"HEAD", "/requests/x", auth, ""},
		{"GET", "/requests/none", auth, ""},
		{"GET", "/requests/x?wait=", auth, ""},
		{"GET", "/requests/x?wait=abc", auth, ""},
		{"GET", "/requests/x?wait=-1s", auth, ""},
		{"GET", "/requests/x?wait=5", auth, ""},
		{"GET", "/requests/ready?wait=5m", auth, ""},
		{"GET", "/requests/ready?wait=1h30m&wait=x", auth, ""},
		{"GET", "/requests/inv?wait=1.5s", auth, ""},
		{"GET", "/requests/slow?wait=10ms", auth, ""},
		{"GET", "/requests/slow?wait=0", auth, ""},
		{"GET", "/requests/slow?wait=-0s", auth, ""},
		{"GET", "/requests/none?wait=1s", auth, ""},
		{"GET", "/requests/x?wait=1%73", auth, ""},
		{"GET", "/requests/x?wait;=1s", auth, ""},
		{"PUT", "/requests/x", auth, `{"model":"m","revision":"r1","include":["*"],"priority":3}`},
		{"PUT", "/requests/x", auth, ` {"name":"x","model":"m"}  ` + "\n"},
		{"PUT", "/requests/x", auth, `{"name":"y","model":"m"}`},
		{"PUT", "/requests/x", auth, `{"model":"m","zzz":1}`},
		{"PUT", "/requests/x", auth, `{"model":"m"}{"model":"m"}`},
		{"PUT", "/requests/x", auth, `{"model":"m"} x`},
		{"PUT", "/requests/x", auth, ``},
		{"PUT", "/requests/bad", auth, `{"model":"nope"}`},
		{"PUT", "/requests/fail", auth, `{"model":"m"}`},
		{"PUT", "/requests/x", with(auth, "Content-Type", "text/plain"), `{"model":"m<&>"}`},
		{"DELETE", "/requests/x", auth, ""},
		{"DELETE", "/requests/none", auth, ""},
		{"DELETE", "/requests/err", auth, ""},
		{"POST", "/requests/x", auth, ""},
		{"PATCH", "/requests/x", nil, ""},
		{"GET", "/requests/%78", auth, ""},
		{"GET", "/requests//x", auth, ""},
	} {
		cases = append(cases, Case{API: "local", Method: c.m, Target: c.t, Headers: c.h, Body: c.body})
	}
	out := []Result{}
	for _, c := range cases {
		addr := map[string]string{"lan": lan, "local": local, "pull": pull, "relay": relay}[c.API]
		out = append(out, roundTrip(addr, c))
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	must(enc.Encode(out))
}
