package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queue struct {
	msgs  []string
	wait  []chan string // cap 1; FIFO order of waiters
}

type broker struct {
	mu sync.Mutex
	m  map[string]*queue
}

func (b *broker) q(name string) *queue {
	q, ok := b.m[name]
	if !ok {
		q = &queue{}
		b.m[name] = q
	}
	return q
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	q := b.q(name)
	if len(q.wait) > 0 {
		ch := q.wait[0]
		q.wait = q.wait[1:]
		b.mu.Unlock()
		select {
		case ch <- msg:
		default:
			b.mu.Lock()
			q.msgs = append([]string{msg}, q.msgs...)
			b.mu.Unlock()
		}
		return
	}
	q.msgs = append(q.msgs, msg)
	b.mu.Unlock()
}

func (b *broker) get(name string, wait time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.q(name)
	if len(q.msgs) > 0 {
		m := q.msgs[0]
		q.msgs = q.msgs[1:]
		b.mu.Unlock()
		return m, true
	}
	if wait == 0 {
		b.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.wait = append(q.wait, ch)
	b.mu.Unlock()

	select {
	case m := <-ch:
		return m, true
	case <-time.After(wait):
		b.mu.Lock()
		for i, w := range q.wait {
			if w == ch {
				q.wait = append(q.wait[:i], q.wait[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		select {
		case m := <-ch:
			return m, true
		default:
			return "", false
		}
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: ", os.Args[0], " <port>")
	}
	b := &broker{m: make(map[string]*queue)}
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.put(name, v)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			var d time.Duration
			if ts := r.URL.Query().Get("timeout"); ts != "" {
				n, err := strconv.Atoi(ts)
				if err != nil || n < 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				d = time.Duration(n) * time.Second
			}
			msg, ok := b.get(name, d)
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(msg))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	addr := ":" + os.Args[1]
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatal(err)
	}
}
