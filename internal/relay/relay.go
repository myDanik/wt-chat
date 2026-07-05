package relay

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/quic-go/webtransport-go"
)

type Handshake struct {
	UserID   string `json:"user_id"`
	TargetID string `json:"target_id"`
}

type Registry struct {
	mu       sync.Mutex
	sessions map[string]*webtransport.Session
}

func NewRegistry() *Registry {
	return &Registry{sessions: make(map[string]*webtransport.Session)}
}

func (r *Registry) Register(userID string, session *webtransport.Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions[userID] = session
}

func (r *Registry) Unregister(userID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sessions, userID)
}

func (r *Registry) Get(userID string) (*webtransport.Session, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sessions[userID]
	return s, ok
}

func Bridge(ctx context.Context, source, sink *webtransport.Session) {
	errCh := make(chan error, 2)

	go func() { errCh <- forward(ctx, source, sink, "source->sink") }()
	go func() { errCh <- forward(ctx, sink, source, "sink->source") }()

	err := <-errCh
	log.Printf("[relay] bridge closed: %v", err)

	source.CloseWithError(0, "relay closed")
	sink.CloseWithError(0, "relay closed")
}

func forward(ctx context.Context, from, to *webtransport.Session, direction string) error {
	count := 0
	for {
		datagram, err := from.ReceiveDatagram(ctx)
		if err != nil {
			return fmt.Errorf("%s: receive failed after %d datagrams: %w", direction, count, err)
		}

		if err := to.SendDatagram(datagram); err != nil {
			return fmt.Errorf("%s: send failed after %d datagrams: %w", direction, count, err)
		}

		count++
	}
}
