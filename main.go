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

// queue — одна именованная FIFO-очередь. В каждый момент непусто не более
// одного из полей: пришедшее сообщение сразу отдаётся самому раннему
// ожидающему читателю, поэтому сообщения и читатели одновременно не копятся.
type queue struct {
	mu      sync.Mutex
	msgs    []string      // накопленные сообщения, FIFO
	waiters []chan string // ожидающие читатели, FIFO
}

func (q *queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w <- msg // канал буферизован (cap 1); читатель снимается из waiters под мьютексом, значит он жив
		return
	}
	q.msgs = append(q.msgs, msg)
}

func (q *queue) get(timeout time.Duration) (string, bool) {
	q.mu.Lock()
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch) // встаём в конец очереди ожидающих
	q.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(timeout):
		q.mu.Lock()
		for i, w := range q.waiters {
			if w == ch { // ещё в очереди — снимаем себя и честно отдаём таймаут
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				q.mu.Unlock()
				return "", false
			}
		}
		q.mu.Unlock()
		return <-ch, true // конкурентный put уже вынул нас и положил сообщение в канал
	}
}

// broker хранит очереди по имени и создаёт их при первом обращении.
type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func (b *broker) queue(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	q := b.queue(name)
	switch r.Method {
	case http.MethodPut:
		msg := r.URL.Query().Get("v")
		if msg == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q.put(msg)
	case http.MethodGet:
		timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
		if msg, ok := q.get(time.Duration(timeout) * time.Second); ok {
			w.Write([]byte(msg))
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: queue-broker <port>")
	}
	b := &broker{queues: make(map[string]*queue)}
	log.Fatal(http.ListenAndServe(":"+os.Args[1], b))
}
