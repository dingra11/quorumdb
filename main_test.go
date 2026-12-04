package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func makeNode(t *testing.T, id string) *Node {
	t.Helper()
	n, e := newNode(id, filepath.Join(t.TempDir(), "state.json"), nil)
	if e != nil {
		t.Fatal(e)
	}
	return n
}
func TestVotesPersist(t *testing.T) {
	n := makeNode(t, "a")
	if !n.vote(Vote{1, "b", 0, 0}).OK || n.vote(Vote{1, "c", 0, 0}).OK {
		t.Fatal("double vote")
	}
	r, e := newNode("a", n.path, nil)
	if e != nil || r.s.Vote != "b" {
		t.Fatal("lost vote")
	}
}
func TestLogConflict(t *testing.T) {
	n := makeNode(t, "a")
	if !n.append(Append{1, "b", 0, 0, []Entry{{1, "k", "old"}}, 0}).OK {
		t.Fatal()
	}
	if !n.append(Append{2, "c", 0, 0, []Entry{{2, "k", "new"}}, 1}).OK {
		t.Fatal()
	}
	if n.snapshot()["data"].(map[string]string)["k"] != "new" {
		t.Fatal()
	}
	if n.append(Append{3, "d", 0, 0, []Entry{{3, "k", "bad"}}, 1}).OK {
		t.Fatal("overwrote commit")
	}
}
func TestQuorum(t *testing.T) {
	a, b, c := makeNode(t, "a"), makeNode(t, "b"), makeNode(t, "c")
	s1, s2 := httptest.NewServer(b.handler()), httptest.NewServer(c.handler())
	defer s1.Close()
	defer s2.Close()
	a.peers = []string{s1.URL, s2.URL}
	a.deadline = time.Now().Add(-time.Second)
	a.election()
	if a.role != "leader" {
		t.Fatal("no leader")
	}
	done := make(chan error, 1)
	go func() { done <- a.put("hello", "world") }()
	for i := 0; i < 20; i++ {
		a.round()
		time.Sleep(20 * time.Millisecond)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	a.round()
	if b.snapshot()["data"].(map[string]string)["hello"] != "world" {
		t.Fatal("not replicated")
	}
	s1.Close()
	s2.Close()
	go func() { done <- a.put("isolated", "no") }()
	for i := 0; i < 8; i++ {
		a.round()
	}
	if e := <-done; e == nil {
		t.Fatal("minority committed")
	}
	if _, ok := a.snapshot()["data"].(map[string]string)["isolated"]; ok {
		t.Fatal()
	}
}
func TestHTTP(t *testing.T) {
	n := makeNode(t, "a")
	r := httptest.NewRecorder()
	n.handler().ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/api/write", nil))
	if r.Code != 405 {
		t.Fatal(fmt.Sprint(r.Code))
	}
}
