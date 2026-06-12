package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// hub manages all active WebSocket connections
type hub struct {
	mu        sync.Mutex
	clients   map[*websocket.Conn]bool
	broadcast chan []byte
}

func newHub() *hub {
	return &hub{
		clients:   make(map[*websocket.Conn]bool),
		broadcast: make(chan []byte, 64),
	}
}

func (h *hub) run() {
	for msg := range h.broadcast {
		h.mu.Lock()
		for conn := range h.clients {
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				conn.Close()
				delete(h.clients, conn)
			}
		}
		h.mu.Unlock()
	}
}

func (h *hub) send(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	h.broadcast <- b
}

func handleWS(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("ws upgrade error: %v", err)
			return
		}
		h.mu.Lock()
		h.clients[conn] = true
		h.mu.Unlock()
		log.Println("ws client connected")

		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				h.mu.Lock()
				delete(h.clients, conn)
				h.mu.Unlock()
				break
			}
		}
	}
}
func consumeRegimeEvents(broker string, h *hub) {
	ctx := context.Background()
	consumer := kafka.NewConsumer(broker, "regime-events", "gateway-group")
	defer consumer.Close()

	log.Println("gateway listening for regime events...")
	for {
		var event models.RegimeEvent
		if _, err := consumer.Decode(ctx, &event); err != nil {
			log.Printf("regime event decode error: %v", err)
			continue
		}
		log.Printf("broadcasting regime event: %s/%s z=%.2f", event.SymbolA, event.SymbolB, event.ZScore)
		h.send(event)
	}
}
