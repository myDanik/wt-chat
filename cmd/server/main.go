package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"

	"WTPractice/internal/relay"
	"WTPractice/internal/wtutil"
)

const listenAddr = "0.0.0.0:4433"

type pairWaiter struct {
	mu      sync.Mutex
	waiting map[string]*webtransport.Session
}

func newPairWaiter() *pairWaiter {
	return &pairWaiter{waiting: make(map[string]*webtransport.Session)}
}

func (p *pairWaiter) tryPair(userID string, targetID string, session *webtransport.Session) (*webtransport.Session, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if peer, ok := p.waiting[targetID]; ok {
		delete(p.waiting, targetID)
		return peer, true
	}

	p.waiting[userID] = session
	return nil, false
}

func main() {
	tlsConfig, err := wtutil.SelfSignedTLSConfig()
	if err != nil {
		log.Fatalf("[server] failed to generate TLS config: %v", err)
	}

	router := chi.NewRouter()

	h3Server := &http3.Server{
		Addr:            listenAddr,
		Handler:         router,
		TLSConfig:       tlsConfig,
		EnableDatagrams: true,
	}

	webtransport.ConfigureHTTP3Server(h3Server)

	wtServer := &webtransport.Server{
		H3: h3Server,
	}

	registry := relay.NewRegistry()
	waiter := newPairWaiter()

	router.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	router.HandleFunc("/wt", func(w http.ResponseWriter, r *http.Request) {
		session, err := wtServer.Upgrade(w, r)
		if err != nil {
			log.Printf("[server] failed to upgrade to WebTransport: %v", err)
			return
		}

		go handleSession(session, registry, waiter)
	})

	log.Printf("[server] starting HTTP/3 + WebTransport relay on %s...", listenAddr)
	if err := wtServer.ListenAndServe(); err != nil {
		log.Fatalf("[server] server stopped: %v", err)
	}
}

func handleSession(session *webtransport.Session, registry *relay.Registry, waiter *pairWaiter) {
	ctx, cancel := context.WithTimeout(session.Context(), 30*time.Second)
	defer cancel()

	stream, err := session.AcceptStream(ctx)
	if err != nil {
		log.Printf("[server] failed to accept handshake stream: %v", err)
		session.CloseWithError(0, "handshake failed")
		return
	}

	raw, err := io.ReadAll(stream)
	if err != nil {
		log.Printf("[server] failed to read handshake: %v", err)
		session.CloseWithError(0, "handshake failed")
		return
	}

	var hs relay.Handshake
	if err := json.Unmarshal(raw, &hs); err != nil {
		log.Printf("[server] invalid handshake payload: %v", err)
		session.CloseWithError(0, "invalid handshake")
		return
	}

	log.Printf("[server] client connected: user_id=%s target_id=%s", hs.UserID, hs.TargetID)
	registry.Register(hs.UserID, session)
	defer registry.Unregister(hs.UserID)

	peer, matched := waiter.tryPair(hs.UserID, hs.TargetID, session)
	if !matched {
		log.Printf("[server] user_id=%s waiting for target_id=%s", hs.UserID, hs.TargetID)
		<-session.Context().Done()
		return
	}

	log.Printf("[server] pair matched: %s <-> %s, starting relay", hs.UserID, hs.TargetID)
	relay.Bridge(session.Context(), session, peer)
}
