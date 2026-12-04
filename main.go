package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Entry struct {
	Term  int    `json:"term"`
	Key   string `json:"key"`
	Value string `json:"value"`
}
type State struct {
	Term   int     `json:"term"`
	Vote   string  `json:"vote"`
	Log    []Entry `json:"log"`
	Commit int     `json:"commit"`
}
type Vote struct {
	Term      int
	Candidate string
	LastIndex int
	LastTerm  int
}
type Append struct {
	Term      int
	Leader    string
	PrevIndex int
	PrevTerm  int
	Entries   []Entry
	Commit    int
}
type Reply struct {
	Term int
	OK   bool
}
type Node struct {
	mu           sync.Mutex
	proposal     sync.Mutex
	id, path     string
	peers        []string
	s            State
	role, leader string
	deadline     time.Time
	next, match  map[string]int
	client       *http.Client
}

func newNode(id, path string, peers []string) (*Node, error) {
	n := &Node{id: id, path: path, peers: peers, role: "follower", client: &http.Client{Timeout: 220 * time.Millisecond}, next: map[string]int{}, match: map[string]int{}}
	b, e := os.ReadFile(path)
	if e == nil {
		if e = json.Unmarshal(b, &n.s); e != nil {
			return nil, e
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	if n.s.Commit < 0 || n.s.Commit > len(n.s.Log) {
		return nil, errors.New("invalid persisted commit")
	}
	n.reset()
	return n, nil
}
func (n *Node) reset() {
	n.deadline = time.Now().Add(time.Duration(550+rand.Intn(400)) * time.Millisecond)
}
func (n *Node) persist() {
	if e := os.MkdirAll(filepath.Dir(n.path), 0700); e != nil {
		panic(e)
	}
	b, e := json.Marshal(n.s)
	if e != nil {
		panic(e)
	}
	f, e := os.CreateTemp(filepath.Dir(n.path), "state-")
	if e != nil {
		panic(e)
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(b); e != nil {
		panic(e)
	}
	if e = f.Sync(); e != nil {
		panic(e)
	}
	if e = f.Close(); e != nil {
		panic(e)
	}
	if e = os.Rename(f.Name(), n.path); e != nil {
		panic(e)
	}
	d, e := os.Open(filepath.Dir(n.path))
	if e != nil {
		panic(e)
	}
	defer d.Close()
	if e = d.Sync(); e != nil {
		panic(e)
	}
}
func (n *Node) termAt(i int) int {
	if i == 0 {
		return 0
	}
	return n.s.Log[i-1].Term
}
func (n *Node) follow(t int) {
	if t > n.s.Term {
		n.s.Term = t
		n.s.Vote = ""
		n.persist()
	}
	n.role = "follower"
	n.leader = ""
	n.reset()
}
func (n *Node) vote(v Vote) Reply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if v.Term < n.s.Term {
		return Reply{n.s.Term, false}
	}
	if v.Term > n.s.Term {
		n.follow(v.Term)
	}
	l := len(n.s.Log)
	fresh := v.LastTerm > n.termAt(l) || (v.LastTerm == n.termAt(l) && v.LastIndex >= l)
	ok := fresh && (n.s.Vote == "" || n.s.Vote == v.Candidate)
	if ok {
		n.s.Vote = v.Candidate
		n.persist()
		n.reset()
	}
	return Reply{n.s.Term, ok}
}
func (n *Node) append(a Append) Reply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if a.Term < n.s.Term {
		return Reply{n.s.Term, false}
	}
	n.follow(a.Term)
	n.leader = a.Leader
	if a.PrevIndex < 0 || a.PrevIndex > len(n.s.Log) || n.termAt(a.PrevIndex) != a.PrevTerm {
		return Reply{n.s.Term, false}
	}
	for j, e := range a.Entries {
		i := a.PrevIndex + j
		if i < len(n.s.Log) && n.s.Log[i].Term != e.Term {
			if i < n.s.Commit {
				return Reply{n.s.Term, false}
			}
			n.s.Log = n.s.Log[:i]
		}
		if i == len(n.s.Log) {
			n.s.Log = append(n.s.Log, e)
		}
	}
	if a.Commit > n.s.Commit {
		n.s.Commit = min(a.Commit, a.PrevIndex+len(a.Entries))
	}
	n.persist()
	return Reply{n.s.Term, true}
}
func (n *Node) rpc(peer, route string, v any) (Reply, error) {
	b, _ := json.Marshal(v)
	r, e := n.client.Post(peer+route, "application/json", bytes.NewReader(b))
	if e != nil {
		return Reply{}, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return Reply{}, fmt.Errorf("rpc status %d", r.StatusCode)
	}
	var x Reply
	e = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&x)
	return x, e
}
func (n *Node) election() {
	n.mu.Lock()
	if n.role == "leader" || time.Now().Before(n.deadline) {
		n.mu.Unlock()
		return
	}
	n.role = "candidate"
	n.s.Term++
	n.s.Vote = n.id
	n.leader = ""
	n.reset()
	n.persist()
	v := Vote{n.s.Term, n.id, len(n.s.Log), n.termAt(len(n.s.Log))}
	n.mu.Unlock()
	ch := make(chan Reply, len(n.peers))
	for _, p := range n.peers {
		go func(p string) { r, _ := n.rpc(p, "/raft/vote", v); ch <- r }(p)
	}
	votes := 1
	for range n.peers {
		r := <-ch
		n.mu.Lock()
		if r.Term > n.s.Term {
			n.follow(r.Term)
		}
		n.mu.Unlock()
		if r.OK {
			votes++
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role == "candidate" && n.s.Term == v.Term && votes >= (len(n.peers)+1)/2+1 {
		n.role = "leader"
		n.leader = n.id
		for _, p := range n.peers {
			n.next[p] = len(n.s.Log) + 1
			n.match[p] = 0
		}
		n.s.Log = append(n.s.Log, Entry{Term: n.s.Term})
		n.persist()
	}
}
func (n *Node) replicate(p string) {
	n.mu.Lock()
	if n.role != "leader" {
		n.mu.Unlock()
		return
	}
	idx := n.next[p]
	if idx < 1 {
		idx = 1
	}
	prev := idx - 1
	a := Append{n.s.Term, n.id, prev, n.termAt(prev), append([]Entry(nil), n.s.Log[prev:]...), n.s.Commit}
	n.mu.Unlock()
	r, e := n.rpc(p, "/raft/append", a)
	if e != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Term > n.s.Term {
		n.follow(r.Term)
		return
	}
	if n.role != "leader" || a.Term != n.s.Term {
		return
	}
	if r.OK {
		m := prev + len(a.Entries)
		n.match[p] = max(n.match[p], m)
		n.next[p] = n.match[p] + 1
	} else if n.next[p] == idx {
		n.next[p] = max(1, idx-1)
	}
}
func (n *Node) round() {
	n.mu.Lock()
	leader := n.role == "leader"
	n.mu.Unlock()
	if !leader {
		return
	}
	var wg sync.WaitGroup
	for _, p := range n.peers {
		wg.Add(1)
		go func(p string) { defer wg.Done(); n.replicate(p) }(p)
	}
	wg.Wait()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != "leader" {
		return
	}
	for i := len(n.s.Log); i > n.s.Commit; i-- {
		if n.termAt(i) != n.s.Term {
			continue
		}
		count := 1
		for _, m := range n.match {
			if m >= i {
				count++
			}
		}
		if count >= (len(n.peers)+1)/2+1 {
			n.s.Commit = i
			n.persist()
			break
		}
	}
}
func (n *Node) run() {
	t := time.NewTicker(80 * time.Millisecond)
	defer t.Stop()
	for range t.C {
		n.election()
		n.round()
	}
}
func (n *Node) put(k, v string) error {
	if k == "" || len(k) > 256 || len(v) > 65536 {
		return errors.New("invalid key/value")
	}
	n.proposal.Lock()
	defer n.proposal.Unlock()
	n.mu.Lock()
	if n.role != "leader" {
		n.mu.Unlock()
		return errors.New("not leader")
	}
	term := n.s.Term
	n.s.Log = append(n.s.Log, Entry{term, k, v})
	idx := len(n.s.Log)
	n.persist()
	n.mu.Unlock()
	until := time.Now().Add(2 * time.Second)
	for time.Now().Before(until) {
		n.mu.Lock()
		ok := n.s.Commit >= idx && idx <= len(n.s.Log) && n.termAt(idx) == term
		lost := n.role != "leader" || n.s.Term != term
		n.mu.Unlock()
		if ok {
			return nil
		}
		if lost {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	return errors.New("commit not confirmed; outcome unknown")
}
func (n *Node) snapshot() map[string]any {
	n.mu.Lock()
	defer n.mu.Unlock()
	kv := map[string]string{}
	for _, e := range n.s.Log[:n.s.Commit] {
		if e.Key != "" {
			kv[e.Key] = e.Value
		}
	}
	return map[string]any{"id": n.id, "role": n.role, "leader": n.leader, "term": n.s.Term, "commit": n.s.Commit, "log_length": len(n.s.Log), "peers": n.peers, "data": kv, "read_consistency": "local committed snapshot; may be stale"}
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if r.Method != "POST" {
		http.Error(w, "POST required", 405)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	if e := json.NewDecoder(r.Body).Decode(v); e != nil {
		http.Error(w, "invalid JSON", 400)
		return false
	}
	return true
}
func send(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func (n *Node) handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var v Vote
		if decode(w, r, &v) {
			send(w, n.vote(v))
		}
	})
	m.HandleFunc("/raft/append", func(w http.ResponseWriter, r *http.Request) {
		var a Append
		if decode(w, r, &a) {
			send(w, n.append(a))
		}
	})
	m.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) { send(w, n.snapshot()) })
	m.HandleFunc("/api/write", func(w http.ResponseWriter, r *http.Request) {
		var v struct{ Key, Value string }
		if !decode(w, r, &v) {
			return
		}
		if e := n.put(v.Key, v.Value); e != nil {
			http.Error(w, e.Error(), 409)
			return
		}
		send(w, n.snapshot())
	})
	m.Handle("/", http.FileServer(http.Dir("web")))
	return m
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func main() {
	ps := []string{}
	for _, p := range strings.Split(os.Getenv("PEERS"), ",") {
		if p != "" {
			ps = append(ps, strings.TrimRight(p, "/"))
		}
	}
	n, e := newNode(env("NODE_ID", "node1"), env("STATE_PATH", "data/state.json"), ps)
	if e != nil {
		log.Fatal(e)
	}
	go n.run()
	log.Fatal((&http.Server{Addr: env("ADDR", "127.0.0.1:8080"), Handler: n.handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 8 * time.Second, MaxHeaderBytes: 16384}).ListenAndServe())
}
