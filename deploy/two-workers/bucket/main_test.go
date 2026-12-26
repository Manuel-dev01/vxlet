package main

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "a-secret-for-the-tests"

// signedRequest signs as AWS documents it, apart from the server's own code but for the hashes.
func signedRequest(t *testing.T, server, method, path, body string, headers map[string]string) *http.Request {
	t.Helper()
	r, err := http.NewRequest(method, server+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	r.Header.Set("x-amz-date", now.Format(instant))
	r.Header.Set("x-amz-content-sha256", hash([]byte(body)))
	path, query, _ := strings.Cut(path, "?")
	canonical := fmt.Sprintf("%s\n%s\n%s\nhost:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n\nhost;x-amz-content-sha256;x-amz-date\n%s",
		method, path, query, r.URL.Host, hash([]byte(body)), now.Format(instant), hash([]byte(body)))
	scope := now.Format(day) + "/here/s3/aws4_request"
	key := sign(sign(sign(sign([]byte("AWS4"+testKey), now.Format(day)), "here"), "s3"), "aws4_request")
	signature := hex.EncodeToString(sign(key, "AWS4-HMAC-SHA256\n"+now.Format(instant)+"\n"+scope+"\n"+hash([]byte(canonical))))
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=me/"+scope+", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="+signature)
	return r
}

func ask(t *testing.T, r *http.Request) (int, string, http.Header) {
	t.Helper()
	answer, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer answer.Body.Close()
	body, err := io.ReadAll(answer.Body)
	if err != nil {
		t.Fatal(err)
	}
	return answer.StatusCode, string(body), answer.Header
}

func serve(t *testing.T) string {
	server := httptest.NewServer(newStore(t.TempDir(), "pool", "me", testKey))
	t.Cleanup(server.Close)
	return server.URL
}

func TestObjects(t *testing.T) {
	server := serve(t)
	old, changed := tag([]byte("0123456789")), tag([]byte("other"))
	for _, step := range []struct {
		name, method, path, body string
		headers                  map[string]string
		status                   int
		want                     string
	}{
		{"nothing there", "GET", "/pool/a/00/07", "", nil, 404, "NoSuchKey"},
		{"a condition on nothing", "PUT", "/pool/a/00/07", "x", map[string]string{"If-Match": old}, 404, "NoSuchKey"},
		{"the first", "PUT", "/pool/a/00/07", "0123456789", map[string]string{"If-None-Match": "*"}, 200, ""},
		{"not the first", "PUT", "/pool/a/00/07", "x", map[string]string{"If-None-Match": "*"}, 412, "PreconditionFailed"},
		{"whole", "GET", "/pool/a/00/07", "", nil, 200, "0123456789"},
		{"a part", "GET", "/pool/a/00/07", "", map[string]string{"Range": "bytes=2-4"}, 206, "234"},
		{"a part past the end", "GET", "/pool/a/00/07", "", map[string]string{"Range": "bytes=8-99"}, 206, "89"},
		{"from a place on", "GET", "/pool/a/00/07", "", map[string]string{"Range": "bytes=7-"}, 206, "789"},
		{"the last bytes", "GET", "/pool/a/00/07", "", map[string]string{"Range": "bytes=-2"}, 206, "89"},
		{"a part that is not there", "GET", "/pool/a/00/07", "", map[string]string{"Range": "bytes=10-12"}, 416, "InvalidRange"},
		{"on another tag", "PUT", "/pool/a/00/07", "x", map[string]string{"If-Match": changed}, 412, "PreconditionFailed"},
		{"on its tag", "PUT", "/pool/a/00/07", "other", map[string]string{"If-Match": old}, 200, ""},
		{"as last written", "GET", "/pool/a/00/07", "", nil, 200, "other"},
		{"a late delete", "DELETE", "/pool/a/00/07", "", map[string]string{"If-Match": old}, 412, "PreconditionFailed"},
		{"list", "GET", "/pool?list-type=2&prefix=a%2F", "", nil, 200, "<Key>a/00/07</Key>"},
		{"list of nothing", "GET", "/pool?list-type=2&prefix=b", "", nil, 200, "<KeyCount>0</KeyCount>"},
		{"delete", "DELETE", "/pool/a/00/07", "", map[string]string{"If-Match": changed}, 204, ""},
		{"gone", "HEAD", "/pool/a/00/07", "", nil, 404, ""},
		{"another bucket", "GET", "/other/a", "", nil, 404, "NoSuchBucket"},
		{"out of the directory", "GET", "/pool/%2E%2E/secret", "", nil, 403, ""}, // S3 signs the path as sent, and this is not a name of virtax's
		{"adding to an object", "PUT", "/pool/b", "x", map[string]string{"x-amz-write-offset-bytes": "3"}, 501, "NotImplemented"},
	} {
		status, body, _ := ask(t, signedRequest(t, server, step.method, step.path, step.body, step.headers))
		if status != step.status || !strings.Contains(body, step.want) {
			t.Fatalf("%s: got %d %q, want %d with %q", step.name, status, body, step.status, step.want)
		}
	}
}

func TestNamesStayInside(t *testing.T) {
	s := newStore(t.TempDir(), "pool", "me", testKey)
	for _, path := range []string{"/pool/../x", "/pool/a/../../x", "/pool//etc", "/pool/a/", "/pool/a.new"} {
		r := httptest.NewRequest("GET", "http://host/", bytes.NewReader(nil))
		r.URL.Path = path
		if key, err := s.key(r); err == nil {
			t.Errorf("%s was taken as %q", path, key)
		}
	}
}

func TestSignature(t *testing.T) {
	server := serve(t)
	for name, spoil := range map[string]func(r *http.Request){
		"none":            func(r *http.Request) { r.Header.Del("Authorization") },
		"another method":  func(r *http.Request) { r.Method = "HEAD" },
		"another object":  func(r *http.Request) { r.URL.Path = "/pool/b" },
		"an old request":  func(r *http.Request) { r.Header.Set("x-amz-date", "20200101T000000Z") },
		"another content": func(r *http.Request) { r.Header.Set("x-amz-content-sha256", hash([]byte("other"))) },
	} {
		r := signedRequest(t, server, "GET", "/pool/a", "", nil)
		spoil(r)
		if status, _, _ := ask(t, r); status != 403 {
			t.Errorf("%s: got %d, want 403", name, status)
		}
	}
	r := signedRequest(t, server, "PUT", "/pool/a", "signed", nil)
	r.Body = io.NopCloser(strings.NewReader("forged"))
	if status, body, _ := ask(t, r); status != 400 {
		t.Errorf("a body that is not the signed one: got %d %s, want 400", status, body)
	}
}

// Of many writers on the same tag, one is taken: virtax's pool rests on this.
func TestOneWriterWins(t *testing.T) {
	server := serve(t)
	if status, _, _ := ask(t, signedRequest(t, server, "PUT", "/pool/a", "start", nil)); status != 200 {
		t.Fatal(status)
	}
	var won, lost atomic.Int32
	var all sync.WaitGroup
	for i := range 16 {
		r := signedRequest(t, server, "PUT", "/pool/a", fmt.Sprint("writer ", i), map[string]string{"If-Match": tag([]byte("start"))})
		all.Go(func() {
			answer, err := http.DefaultClient.Do(r)
			if err != nil {
				t.Error(err)
				return
			}
			answer.Body.Close()
			switch answer.StatusCode {
			case 200:
				won.Add(1)
			case 412:
				lost.Add(1)
			}
		})
	}
	all.Wait()
	if won.Load() != 1 || lost.Load() != 15 {
		t.Errorf("%d were taken and %d refused, want 1 and 15", won.Load(), lost.Load())
	}
}
