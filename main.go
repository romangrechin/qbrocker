package main

import (
	"container/list"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	shutdownTimeout   = 5 * time.Second
	readHeaderTimeout = 5 * time.Second
)

type queue struct {
	messages *list.List
	subs     *list.List
	mu       sync.Mutex
}

type broker struct {
	queues map[string]*queue
	done   chan struct{}
	mu     sync.RWMutex
}

func (b *broker) getQueue(name string) *queue {
	// тут можно было бы обернуть в sync.Mutex с одним вызовом Lock()/Unlock(), но падает RPS приблизительно на 5-10%
	b.mu.RLock()
	q, ok := b.queues[name]
	b.mu.RUnlock()
	if ok {
		return q
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if q, ok := b.queues[name]; ok {
		return q
	}
	q = &queue{messages: list.New(), subs: list.New()}
	b.queues[name] = q
	return q
}

func (b *broker) put(name, msg string) {
	q := b.getQueue(name)
	q.mu.Lock()
	defer q.mu.Unlock()
	if elem := q.subs.Front(); elem != nil {
		sub := q.subs.Remove(elem).(chan string)
		sub <- msg
		return
	}
	q.messages.PushBack(msg)
}

func (b *broker) get(ctx context.Context, name string, timeout time.Duration) (string, bool) {
	q := b.getQueue(name)
	q.mu.Lock()
	if e := q.messages.Front(); e != nil {
		msg := q.messages.Remove(e).(string)
		q.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		q.mu.Unlock()
		return "", false
	}
	sub := make(chan string, 1)
	elem := q.subs.PushBack(sub)
	q.mu.Unlock()

	select {
	case msg := <-sub:
		return msg, true
	case <-time.After(timeout):
	case <-ctx.Done():
	case <-b.done:
	}

	// тут может возникнуть гонка с put, поэтому добавлен второй select для попытки получения сообщения из очереди.
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case msg := <-sub:
		return msg, true
	default:
		q.subs.Remove(elem)
		return "", false
	}
}

func main() {
	port := flag.Int("port", 8080, "listen port")
	flag.Parse()

	b := &broker{queues: make(map[string]*queue), done: make(chan struct{})}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			w.WriteHeader(http.StatusBadRequest)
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
		case http.MethodGet:
			var timeout time.Duration
			if t := r.URL.Query().Get("timeout"); t != "" {
				n, err := strconv.Atoi(t)
				if err != nil || n < 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				timeout = time.Duration(n) * time.Second
			}
			msg, ok := b.get(r.Context(), name, timeout)
			if !ok {
				select {
				case <-b.done:
					w.WriteHeader(http.StatusServiceUnavailable)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
				return
			}
			fmt.Fprint(w, msg)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		close(b.done)
		serverCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(serverCtx); err != nil {
			log.Printf("server shutdown error: %v", err)
		}
	}()

	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}
