package main

import (
	"container/list"
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type brokerMessage struct {
	queues map[string]*queue
	mu     sync.RWMutex
}

type queue struct {
	mu       sync.Mutex
	waiters  *list.List
	messages *list.List
}

func NewBroker() *brokerMessage {
	return &brokerMessage{queues: make(map[string]*queue)}
}

func (b *brokerMessage) getQueue(name string) *queue {
	b.mu.RLock()
	q, ok := b.queues[name]
	b.mu.RUnlock()
	if ok {
		return q
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok = b.queues[name]
	if !ok {
		q = &queue{messages: list.New(), waiters: list.New()}
		b.queues[name] = q
	}
	return q
}

func (b *brokerMessage) AddMessage(w http.ResponseWriter, r *http.Request) {
	nameQueue := strings.TrimPrefix(r.URL.Path, "/")
	if nameQueue == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	message := r.URL.Query().Get("v")
	if message == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	q := b.getQueue(nameQueue)
	q.mu.Lock()
	if q.waiters.Len() > 0 {
		ch := q.waiters.Front()
		q.waiters.Remove(ch)
		ch.Value.(chan string) <- message
		q.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		return
	}

	q.messages.PushBack(message)
	q.mu.Unlock()

	w.WriteHeader(http.StatusOK)
}

func (b *brokerMessage) GetMessage(w http.ResponseWriter, r *http.Request) {
	nameQueue := strings.TrimPrefix(r.URL.Path, "/")
	if nameQueue == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	q := b.getQueue(nameQueue)
	timeC := r.URL.Query().Get("timeout")
	if timeC == "" {
		q.mu.Lock()
		if q.messages.Len() != 0 {
			message := q.messages.Front()
			q.messages.Remove(message)
			q.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(message.Value.(string)))
			return
		}

		q.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	timeout, err := strconv.Atoi(timeC)
	if err != nil || timeout < 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second*time.Duration(timeout))
	defer cancel()

	q.mu.Lock()
	if q.messages.Len() > 0 {
		message := q.messages.Front()
		q.messages.Remove(message)
		q.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(message.Value.(string)))
		return
	}

	waiter := make(chan string, 1)
	elem := q.waiters.PushBack(waiter)
	q.mu.Unlock()

	select {
	case msg := <-waiter:
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(msg))
	case <-ctx.Done():
		q.mu.Lock()
		q.waiters.Remove(elem)
		q.mu.Unlock()
		select {
		case msg := <-waiter:
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(msg))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}

}

func main() {

	port := flag.String("port", "8080", "порт, на котором запустится брокер сообщений")
	flag.Parse()
	adres := fmt.Sprintf(":%s", *port)
	broker := NewBroker()
	router := http.NewServeMux()
	router.HandleFunc("PUT /{queue}", broker.AddMessage)
	router.HandleFunc("GET /{queue}", broker.GetMessage)
	srv := &http.Server{
		Addr:              adres,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      0,
		IdleTimeout:       60 * time.Second,
	}

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
