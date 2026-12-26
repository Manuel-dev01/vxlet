// Command bucket serves one bucket out of a directory, over the part of S3's protocol that virtax's pool uses: put, get
// with a range, head and delete, each on a condition, and list. It lets two workers share a pool on servers whose kernel
// has no NVMe target. It is for trials: there is one copy of the data, and nothing is synced to the disk at each write.
//
//	BUCKET_KEY=ID:SECRET bucket --dir /var/lib/vxlet-bucket --listen 172.30.0.11:9443 --cert cert.pem --cert-key key.pem
package main

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	maxObject = 64 << 20         // virtax's pieces have 4 MiB
	skew      = 15 * time.Minute // how far a request's clock may be off, as in S3
	day       = "20060102"
	instant   = "20060102T150405Z"
)

func main() {
	dir := flag.String("dir", "", "where the objects are kept")
	name := flag.String("bucket", "pool", "the bucket's name")
	listen := flag.String("listen", "127.0.0.1:9443", "the address to serve on")
	cert := flag.String("cert", "", "the certificate, as PEM; without one it serves plain HTTP")
	certKey := flag.String("cert-key", "", "the certificate's key, as PEM")
	flag.Parse()
	id, secret, ok := strings.Cut(os.Getenv("BUCKET_KEY"), ":")
	if *dir == "" || !ok || id == "" || len(secret) < 16 {
		log.Fatal("bucket: needs --dir, and BUCKET_KEY as ID:SECRET with 16 characters or more in SECRET")
	}
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		log.Fatal("bucket: ", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	server := &http.Server{Addr: *listen, Handler: newStore(*dir, *name, id, secret), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		ending, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ending)
	}()
	log.Printf("bucket: %s on %s", *name, *listen)
	var err error
	if *cert != "" {
		err = server.ListenAndServeTLS(*cert, *certKey)
	} else {
		err = server.ListenAndServe()
	}
	if !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("bucket: ", err)
	}
}

type store struct {
	dir, name, id, secret string
	now                   func() time.Time

	// changing holds up a second change while one is made, so that a condition is still true when the change lands.
	// Readers do not wait: a change puts a whole new file in the place of the old one.
	changing sync.Mutex
}

func newStore(dir, name, id, secret string) *store {
	return &store{dir: dir, name: name, id: id, secret: secret, now: time.Now}
}

// refusal is an error in the words of S3.
type refusal struct {
	status        int
	code, message string
}

func (r refusal) Error() string { return r.code + ": " + r.message }

var (
	errDenied  = refusal{http.StatusForbidden, "AccessDenied", "the request is not signed with the bucket's key"}
	errMissing = refusal{http.StatusNotFound, "NoSuchKey", "there is no such object"}
	errChanged = refusal{http.StatusPreconditionFailed, "PreconditionFailed", "the object is not as the condition says"}
)

func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	err := s.serve(w, r)
	if err == nil {
		return
	}
	var no refusal
	if !errors.As(err, &no) {
		log.Printf("bucket: %s %s: %v", r.Method, r.URL.Path, err)
		no = refusal{http.StatusInternalServerError, "InternalError", "see the log"}
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(no.status)
	if r.Method != http.MethodHead {
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName xml.Name `xml:"Error"`
			Code    string
			Message string
		}{Code: no.code, Message: no.message})
	}
}

func (s *store) serve(w http.ResponseWriter, r *http.Request) error {
	if err := s.signed(r); err != nil {
		return err
	}
	key, err := s.key(r)
	if err != nil {
		return err
	}
	if key == "" {
		switch r.Method {
		case http.MethodHead:
			return nil
		case http.MethodGet:
			return s.list(w, r.URL.Query())
		}
		return refusal{http.StatusNotImplemented, "NotImplemented", "the bucket itself cannot be changed"}
	}
	if r.URL.Query().Has("uploads") || r.URL.Query().Has("uploadId") {
		return refusal{http.StatusNotImplemented, "NotImplemented", "there are no uploads in parts"}
	}
	switch r.Method {
	case http.MethodPut:
		return s.put(w, r, key)
	case http.MethodGet, http.MethodHead:
		return s.get(w, r, key)
	case http.MethodDelete:
		return s.remove(w, r, key)
	}
	return refusal{http.StatusMethodNotAllowed, "MethodNotAllowed", "not a method of an object"}
}

// key is the object that a request names. The bucket is in the host's name or first in the path.
func (s *store) key(r *http.Request) (string, error) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	if !strings.HasPrefix(r.Host, s.name+".") {
		bucket, rest, _ := strings.Cut(path, "/")
		if bucket != s.name {
			return "", refusal{http.StatusNotFound, "NoSuchBucket", "there is no such bucket"}
		}
		path = rest
	}
	// A name is a path under dir here. One that is not a plain path could lead out of it.
	if path != "" && (!filepath.IsLocal(path) || filepath.ToSlash(filepath.Clean(path)) != path || strings.HasSuffix(path, temporary)) {
		return "", refusal{http.StatusBadRequest, "InvalidArgument", "the bucket cannot keep an object of this name"}
	}
	return path, nil
}

const temporary = ".new"

func (s *store) file(key string) string { return filepath.Join(s.dir, filepath.FromSlash(key)) }

func (s *store) read(key string) ([]byte, string, error) {
	data, err := os.ReadFile(s.file(key))
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EISDIR) || errors.Is(err, syscall.ENOTDIR) {
		return nil, "", errMissing
	}
	return data, tag(data), err
}

// tag is an object's ETag: drawn from its bytes, as S3 does for an object that was put in one piece.
func tag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// allowed holds a change against the object as it is. The caller has the lock.
func (s *store) allowed(r *http.Request, key string) error {
	match, none := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
	if match == "" && none == "" {
		return nil
	}
	_, now, err := s.read(key)
	missing := errors.Is(err, errMissing)
	switch {
	case err != nil && !missing:
		return err
	case match != "" && missing:
		return errMissing
	case match != "" && match != "*" && strings.Trim(match, `"`) != strings.Trim(now, `"`):
		return errChanged
	case none != "" && !missing && (none == "*" || strings.Trim(none, `"`) == strings.Trim(now, `"`)):
		return errChanged
	}
	return nil
}

func (s *store) put(w http.ResponseWriter, r *http.Request, key string) error {
	if r.Header.Get("x-amz-write-offset-bytes") != "" || r.Header.Get("x-amz-copy-source") != "" {
		return refusal{http.StatusNotImplemented, "NotImplemented", "an object is only ever put whole"}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxObject))
	if err != nil {
		return refusal{http.StatusBadRequest, "IncompleteBody", "the object did not come whole, or is too large"}
	}
	switch said := r.Header.Get("x-amz-content-sha256"); {
	case strings.HasPrefix(said, "STREAMING-"):
		return refusal{http.StatusNotImplemented, "NotImplemented", "a body in signed chunks is not taken"}
	case said != "UNSIGNED-PAYLOAD" && said != hash(body):
		return refusal{http.StatusBadRequest, "XAmzContentSHA256Mismatch", "the object is not the one that was signed"}
	}
	s.changing.Lock()
	defer s.changing.Unlock()
	if err := s.allowed(r, key); err != nil {
		return err
	}
	file := s.file(key)
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(file+temporary, body, 0o600); err != nil {
		return err
	}
	if err := os.Rename(file+temporary, file); err != nil {
		return err
	}
	w.Header().Set("ETag", tag(body))
	return nil
}

func (s *store) get(w http.ResponseWriter, r *http.Request, key string) error {
	data, now, err := s.read(key)
	if err != nil {
		return err
	}
	if match := r.Header.Get("If-Match"); match != "" && match != "*" && strings.Trim(match, `"`) != strings.Trim(now, `"`) {
		return errChanged
	}
	w.Header().Set("ETag", now)
	w.Header().Set("Content-Type", "application/octet-stream")
	from, to, part, err := span(r.Header.Get("Range"), len(data))
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(data)))
		return err
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.Itoa(to-from))
	if part {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, to-1, len(data)))
		w.WriteHeader(http.StatusPartialContent)
	}
	if r.Method == http.MethodGet {
		_, _ = w.Write(data[from:to]) // nobody is left to tell when this fails
	}
	return nil
}

// span reads a Range header with one range. Others are left out, and the whole is given, as HTTP allows.
func span(header string, size int) (from, to int, part bool, err error) {
	said, ok := strings.CutPrefix(header, "bytes=")
	first, last, two := strings.Cut(said, "-")
	if !ok || !two || strings.Contains(said, ",") {
		return 0, size, false, nil
	}
	beyond := refusal{http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "the object has nothing there"}
	if first == "" { // the last so many bytes
		count, err := strconv.Atoi(last)
		if err != nil || count <= 0 || size == 0 {
			return 0, 0, false, beyond
		}
		return max(0, size-count), size, true, nil
	}
	from, err = strconv.Atoi(first)
	if err != nil || from < 0 || from >= size {
		return 0, 0, false, beyond
	}
	to = size
	if last != "" {
		end, err := strconv.Atoi(last)
		if err != nil || end < from {
			return 0, 0, false, beyond
		}
		to = min(size, end+1)
	}
	return from, to, true, nil
}

func (s *store) remove(w http.ResponseWriter, r *http.Request, key string) error {
	s.changing.Lock()
	defer s.changing.Unlock()
	if err := s.allowed(r, key); err != nil {
		return err
	}
	if err := os.Remove(s.file(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type listed struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name, Prefix          string
	KeyCount, MaxKeys     int
	IsTruncated           bool
	NextContinuationToken string `xml:",omitempty"`
	Contents              []object
}

type object struct {
	Key, LastModified, ETag string
	Size                    int64
}

func (s *store) list(w http.ResponseWriter, query url.Values) error {
	if query.Get("delimiter") != "" {
		return refusal{http.StatusNotImplemented, "NotImplemented", "a list has no folders"}
	}
	answer := listed{Name: s.name, Prefix: query.Get("prefix"), MaxKeys: 1000}
	if most, err := strconv.Atoi(query.Get("max-keys")); err == nil && most > 0 {
		answer.MaxKeys = min(most, answer.MaxKeys)
	}
	after := cmp.Or(query.Get("continuation-token"), query.Get("start-after"))
	var keys []string
	err := filepath.WalkDir(s.dir, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) { // removed since
			return nil
		}
		if err != nil || entry.IsDir() || strings.HasSuffix(path, temporary) {
			return err
		}
		key, err := filepath.Rel(s.dir, path)
		if key = filepath.ToSlash(key); strings.HasPrefix(key, answer.Prefix) && key > after {
			keys = append(keys, key)
		}
		return err
	})
	if err != nil {
		return err
	}
	slices.Sort(keys)
	if len(keys) > answer.MaxKeys {
		keys = keys[:answer.MaxKeys]
		answer.IsTruncated, answer.NextContinuationToken = true, keys[len(keys)-1]
	}
	for _, key := range keys {
		data, now, err := s.read(key)
		if errors.Is(err, errMissing) {
			continue
		}
		if err != nil {
			return err
		}
		changed := s.now()
		if info, err := os.Stat(s.file(key)); err == nil {
			changed = info.ModTime()
		}
		answer.Contents = append(answer.Contents, object{Key: key, LastModified: changed.UTC().Format("2006-01-02T15:04:05.000Z"), ETag: now, Size: int64(len(data))})
	}
	answer.KeyCount = len(answer.Contents)
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(answer)
}

// signed checks a request's signature, AWS's version 4 in the Authorization header.
func (s *store) signed(r *http.Request) error {
	said, ok := strings.CutPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ")
	if !ok {
		return errDenied
	}
	parts := map[string]string{}
	for part := range strings.SplitSeq(said, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		parts[name] = value
	}
	id, scope, _ := strings.Cut(parts["Credential"], "/")
	at, err := time.Parse(instant, r.Header.Get("x-amz-date"))
	if err != nil || id != s.id || at.Sub(s.now()).Abs() > skew {
		return errDenied
	}
	fields := strings.Split(scope, "/") // day, region, service, aws4_request
	names := strings.Split(parts["SignedHeaders"], ";")
	if len(fields) != 4 || fields[0] != at.Format(day) || !slices.Contains(names, "host") {
		return errDenied
	}
	var canonical strings.Builder
	fmt.Fprintf(&canonical, "%s\n%s\n%s\n", r.Method, escaped(r.URL.Path, true), sortedQuery(r.URL.Query()))
	for _, name := range names {
		value := strings.Join(r.Header.Values(name), ",")
		switch name {
		case "host":
			value = r.Host
		case "content-length":
			value = strconv.FormatInt(r.ContentLength, 10)
		}
		fmt.Fprintf(&canonical, "%s:%s\n", name, strings.Join(strings.Fields(value), " "))
	}
	fmt.Fprintf(&canonical, "\n%s\n%s", parts["SignedHeaders"], r.Header.Get("x-amz-content-sha256"))
	key := []byte("AWS4" + s.secret)
	for _, field := range fields {
		key = sign(key, field)
	}
	want := hex.EncodeToString(sign(key, "AWS4-HMAC-SHA256\n"+at.Format(instant)+"\n"+scope+"\n"+hash([]byte(canonical.String()))))
	if !hmac.Equal([]byte(want), []byte(parts["Signature"])) {
		return errDenied
	}
	return nil
}

func sortedQuery(query url.Values) string {
	var pairs []string
	for name, values := range query {
		for _, value := range values {
			pairs = append(pairs, escaped(name, false)+"="+escaped(value, false))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

// escaped writes a string the way AWS does for a signature, which is not quite net/url's way.
func escaped(s string, path bool) string {
	var out strings.Builder
	for _, c := range []byte(s) {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-._~", c) >= 0 || path && c == '/' {
			out.WriteByte(c)
		} else {
			fmt.Fprintf(&out, "%%%02X", c)
		}
	}
	return out.String()
}

func sign(key []byte, text string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(text))
	return mac.Sum(nil)
}

func hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
