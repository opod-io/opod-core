package batch

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Two runs on one directory send every line once: the second is refused at
// once, or waits when it was told to and then continues the record.
func TestOneRunAtATimeOwnsTheWorkDirectory(t *testing.T) {
	fake := newFake("m")
	release := make(chan struct{})
	fake.hold["c0"] = release
	srv := httptest.NewServer(fake)
	defer srv.Close()
	dir := t.TempDir()
	opt := Options{Input: writeInput(t, dir, 20, func(int) string { return "m" }), BaseURL: srv.URL, Dir: filepath.Join(dir, "work"), Concurrency: 1, FileOrder: true}

	type end struct {
		res Result
		err error
	}
	first := make(chan end, 1)
	go func() { r, err := Run(context.Background(), opt); first <- end{r, err} }()
	<-fake.seen // the first run is sending: it owns the directory

	if _, err := Run(context.Background(), opt); !errors.Is(err, ErrDirInUse) {
		t.Fatalf("a second run on a directory in use: want ErrDirInUse, got %v", err)
	}

	// Stopped while it waits: nothing read, nothing sent, to be run again.
	stopped, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	waits := opt
	waits.ReadyTimeout, waits.StopIsCancel = time.Minute, func(context.Context) bool { return false }
	if r, err := Run(stopped, waits); err != nil || !r.Resumable || r.Cancelled || r.OutputPath != "" {
		t.Fatalf("a run stopped while waiting: %+v %v", r, err)
	}

	second := make(chan end, 1)
	go func() { r, err := Run(context.Background(), waits); second <- end{r, err} }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	for name, ch := range map[string]chan end{"first": first, "second": second} {
		if e := <-ch; e.err != nil || e.res.Completed != 20 || e.res.Failed != 0 {
			t.Fatalf("%s run: %+v %v", name, e.res, e.err)
		}
	}
	for i := 0; i < 20; i++ {
		if n := fake.count(fmt.Sprintf("c%d", i)); n != 1 {
			t.Fatalf("line %d was sent %d times", i, n)
		}
	}
}

// The results are delivered while the directory is still owned, so an earlier
// run's upload cannot land after a later run's.
func TestResultsAreDeliveredUnderTheLock(t *testing.T) {
	srv := httptest.NewServer(newFake("m"))
	defer srv.Close()
	dir := t.TempDir()
	opt := Options{Input: writeInput(t, dir, 1, func(int) string { return "m" }), BaseURL: srv.URL, Dir: filepath.Join(dir, "work")}
	inner := opt
	var got Result
	var during error
	opt.Deliver = func(r Result) { got = r; _, during = Run(context.Background(), inner) }
	if _, err := Run(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	if got.Completed != 1 || !errors.Is(during, ErrDirInUse) {
		t.Fatalf("delivered %+v; a run during the delivery got %v, want ErrDirInUse", got, during)
	}
}

// A directory is the record of one input under one model map: anything else is
// refused before a line is sent.
func TestAResumeOfADifferentBatchIsRefused(t *testing.T) {
	fake := newFake("m")
	srv := httptest.NewServer(fake)
	defer srv.Close()
	input := func(n int) string {
		return readFile(t, writeInput(t, t.TempDir(), n, func(int) string { return "m" }))
	}
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, input(2)) }))
	defer files.Close()
	local := writeInput(t, t.TempDir(), 2, func(int) string { return "m" })
	other := writeInput(t, t.TempDir(), 3, func(int) string { return "m" })

	for name, c := range map[string]struct {
		first, then Options
		drop        string // removed between the runs
		refused     string // "" = resumes
	}{
		"the same batch":                  {Options{Input: local}, Options{Input: local}, "", ""},
		"a presigned URL, signed again":   {Options{Input: files.URL + "/a?sig=1", InputPresigned: true}, Options{Input: files.URL + "/a?sig=2", InputPresigned: true}, "", ""},
		"another file":                    {Options{Input: local}, Options{Input: other}, "", "2 lines then, 3 now"},
		"another URL":                     {Options{Input: files.URL + "/a?sig=secret"}, Options{Input: files.URL + "/b?sig=secret"}, "", "/b"},
		"another model map":               {Options{Input: local}, Options{Input: local, ModelMap: map[string]string{"m": "n"}}, "", "model map"},
		"a record that names no manifest": {Options{Input: local}, Options{Input: local}, ManifestFile, ManifestFile},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c.first.BaseURL, c.first.Dir, c.then.BaseURL, c.then.Dir = srv.URL, dir, srv.URL, dir
			if r, err := Run(context.Background(), c.first); err != nil || r.Completed != 2 {
				t.Fatalf("first run: %+v %v", r, err)
			}
			if c.drop != "" {
				if err := os.Remove(filepath.Join(dir, c.drop)); err != nil {
					t.Fatal(err)
				}
			}
			sent := fake.count("c0")
			r, err := Run(context.Background(), c.then)
			if fake.count("c0") != sent {
				t.Fatal("a line was sent again")
			}
			if c.refused == "" {
				if err != nil || r.Completed != 2 {
					t.Fatalf("resume: %+v %v", r, err)
				}
				return
			}
			if !errors.Is(err, ErrDirMismatch) || !strings.Contains(err.Error(), c.refused) || strings.Contains(err.Error(), "secret") {
				t.Fatalf("want ErrDirMismatch naming %q and no URL query, got %v", c.refused, err)
			}
		})
	}
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A stop that cuts an answer's body short is labelled like one that cuts the
// request: by what the stop was, not as a transport failure.
func TestAStopWhileReadingTheAnswerIsNamed(t *testing.T) {
	for _, cancelled := range []bool{true, false} {
		reading := make(chan struct{}, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "{")
			w.(http.Flusher).Flush()
			reading <- struct{}{}
			<-r.Context().Done()
		}))
		dir := t.TempDir()
		ctx, stop := context.WithCancel(context.Background())
		go func() { <-reading; time.Sleep(20 * time.Millisecond); stop() }()
		res, err := Run(ctx, Options{Input: writeInput(t, dir, 1, func(int) string { return "m" }), BaseURL: srv.URL, Dir: dir,
			Drain: 20 * time.Millisecond, StopIsCancel: func(context.Context) bool { return cancelled }})
		srv.Close()
		if err != nil {
			t.Fatal(err)
		}
		want := CodeInterrupted
		if cancelled {
			want = CodeCancelled
		}
		if got := readResults(t, res.ErrorPath)["c0"].Error; got == nil || got.Code != want || res.Cancelled != cancelled {
			t.Fatalf("cancelled=%v: line error %+v, result %+v; want code %s", cancelled, got, res, want)
		}
	}
}

// Progress is one call at a time and the final counts are the last.
func TestProgressCallsNeverOverlapAndEndWithTheFinalCounts(t *testing.T) {
	srv := httptest.NewServer(newFake("m"))
	defer srv.Close()
	for i := 0; i < 20; i++ {
		dir := t.TempDir()
		var active atomic.Int32
		var mu sync.Mutex
		var last Counts
		_, err := Run(context.Background(), Options{Input: writeInput(t, dir, 3, func(int) string { return "m" }), BaseURL: srv.URL, Dir: dir,
			ProgressEvery: 50 * time.Microsecond, Progress: func(c Counts) {
				if active.Add(1) > 1 {
					t.Error("two progress calls at once")
				}
				time.Sleep(time.Millisecond)
				mu.Lock()
				last = c
				mu.Unlock()
				active.Add(-1)
			}})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		if last.Completed != 3 {
			t.Fatalf("the last progress call had %+v", last)
		}
		mu.Unlock()
	}
}

// A line over the limit is refused by its number without being read whole, and
// a line longer than the reader's buffer is still read right.
func TestReadLinesStopsAtTheLimit(t *testing.T) {
	line := func(pad int) string {
		return `{"custom_id":"x","method":"POST","url":"/v1/chat/completions","body":{"p":"` + strings.Repeat("a", pad) + `"}}` + "\n"
	}
	p := filepath.Join(t.TempDir(), "in")
	if err := os.WriteFile(p, []byte(line(1)+line(3<<20)+line(2)), 0o600); err != nil {
		t.Fatal(err)
	}
	got, sum, err := readLines(p, 4<<20)
	if err != nil || len(got) != 3 || len(sum) != 64 || len(got[1].line.Body) < 3<<20 || !bytes.HasSuffix(got[0].line.Body, []byte(`"a"}`)) {
		t.Fatalf("lines %d sum %q err %v", len(got), sum, err)
	}
	// The number is the one an editor shows: from 1, blank lines counted.
	if err := os.WriteFile(p, []byte(line(1)+"\n"+line(3<<20)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readLines(p, 2<<20); err == nil || !strings.Contains(err.Error(), "input line 3 ") {
		t.Fatalf("want line 3 refused, got %v", err)
	}
}
