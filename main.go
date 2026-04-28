package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var offsetCounter int32

type Payload struct {
	Offset    int32     `json:"offset"`
	Timestamp time.Time `json:"timestamp"`
	Topic     string    `json:"topic"`
	Data      string    `json:"data"`
}

type Queue struct {
	channal                    chan Payload
	queueName                  string
	totalMessageCount          int
	numberOfMessaageProcessing int
	processedMesage            int
	mu                         sync.Mutex
}

type Broker struct {
	queues map[string]*Queue
	mu     sync.RWMutex
}

func NewBroker() *Broker {
	return &Broker{
		queues: make(map[string]*Queue),
	}
}

func (b *Broker) PushMessage(payload Payload) error {
	b.mu.RLock()
	queue, ok := b.queues[payload.Topic]
	b.mu.RUnlock()
	if !ok {
		return fmt.Errorf("queue not registred")
	}

	select {
	case queue.channal <- payload:
		queue.mu.Lock()
		queue.totalMessageCount++
		queue.numberOfMessaageProcessing++
		queue.mu.Unlock()
		return nil
	default:
		return fmt.Errorf("queue is full")
	}

}

func (b *Broker) PullMessages(queueName string) (*Payload, error) {
	b.mu.Lock()
	queue, ok := b.queues[queueName]
	b.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("Queue not found")
	}
	select {
	case msg := <-queue.channal:
		queue.mu.Lock()
		queue.numberOfMessaageProcessing--
		queue.processedMesage++
		queue.mu.Unlock()
		return &msg, nil
	default:
		return nil, nil
	}
}

func (b *Broker) ListAllQueues() []map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := []map[string]any{}
	for _, queue := range b.queues {
		queue.mu.Lock()
		result = append(result, map[string]any{
			"queue_name":     queue.queueName,
			"total_messages": queue.totalMessageCount,
			"in_flight":      queue.numberOfMessaageProcessing,
			"processed":      queue.processedMesage,
		})
		queue.mu.Unlock()
	}
	return result
}
func (b *Broker) DeleteQueue(queueName string) (error, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.queues[queueName]
	if ok {
		delete(b.queues, queueName)
		return nil, true
	}
	return fmt.Errorf("queue not found"), false
}
func (b *Broker) RegisterQueue(queueName string, expectedthroughputCount int) (error, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.queues[queueName]
	if ok {
		return nil, true
	}
	queue := &Queue{
		channal:                    make(chan Payload, expectedthroughputCount),
		queueName:                  queueName,
		totalMessageCount:          0,
		numberOfMessaageProcessing: 0,
		processedMesage:            0,
	}
	b.queues[queueName] = queue
	return nil, true
}

// ** handlers
type RegisterQueueRequest struct {
	QueueName string `json:"queuename"`
	Capacity  int    `json:"capacity"`
}

type PushMessageRequest struct {
	Data string `json:"data"`
}

func (b *Broker) HandleRegisterQueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "No handers found", http.StatusNotFound)
		return
	}
	var req RegisterQueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	err, _ := b.RegisterQueue(req.QueueName, req.Capacity)
	if err != nil {
		HandleHttpError(w, err.Error(), http.StatusConflict)
	}
	w.WriteHeader(http.StatusAccepted)

}

func (b *Broker) HandlePushMessage(w http.ResponseWriter, r *http.Request) {
	queueName := r.PathValue("queuename")
	var msg PushMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		HandleHttpError(w, "invalid body", http.StatusBadRequest)
	}

	payload := Payload{
		Offset:    atomic.AddInt32(&offsetCounter, 1),
		Timestamp: time.Now(),
		Topic:     queueName,
		Data:      msg.Data,
	}

	if err := b.PushMessage(payload); err != nil {
		if err.Error() == "queue not registred" {
			HandleHttpError(w, err.Error(), http.StatusNotFound)
		} else {
			HandleHttpError(w, err.Error(), http.StatusServiceUnavailable)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(payload)

}
func (b *Broker) HandlePullMessage(w http.ResponseWriter, r *http.Request) {
	queueName := r.PathValue("queuename")
	msg, err := b.PullMessages(queueName)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if msg == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(msg)
}
func (b *Broker) HandleListQueue(w http.ResponseWriter, r *http.Request) {
	HandleHttpMethodValidation("GET", r, w)
	queuees := b.ListAllQueues()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(queuees)
}

func HandleHttpMethodValidation(allowedMethod string, r *http.Request, w http.ResponseWriter) {
	isAllowed := r.Method == allowedMethod
	if !isAllowed {
		HandleHttpError(w, "handler not found", http.StatusNotFound)
	}
}
func HandleHttpError(w http.ResponseWriter, errorMessage string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(map[string]string{
		"error": errorMessage,
	})
}

func main() {
	broker := NewBroker()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /queues", broker.HandleRegisterQueue)
	mux.HandleFunc("GET /queues", broker.HandleListQueue)

	mux.HandleFunc("POST /queues/{queuename}/messages", broker.HandlePushMessage)
	mux.HandleFunc("GET /queues/{queuename}/messages", broker.HandlePullMessage)

	fmt.Println("broker running on : 8080")
	http.ListenAndServe(":8080", mux)
}
