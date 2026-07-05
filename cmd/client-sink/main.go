package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"log"
	"time"

	"github.com/pion/rtp"
	"github.com/quic-go/webtransport-go"

	"WTPractice/internal/relay"
)

func main() {
	serverURL := flag.String("server", "https://127.0.0.1:4433/wt", "WebTransport endpoint сервера")
	userID := flag.String("user", "sink", "идентификатор текущего клиента")
	targetID := flag.String("target", "source", "идентификатор клиента-отправителя")
	idleTimeout := flag.Duration("idle-timeout", 5*time.Second, "через сколько считать поток завершённым при отсутствии новых пакетов")
	flag.Parse()

	dialer := webtransport.Dialer{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h3"}},
	}
	defer dialer.Close()

	dialCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, session, err := dialer.Dial(dialCtx, *serverURL, nil)
	if err != nil {
		log.Fatalf("[client-sink] failed to dial WebTransport session: %v", err)
	}
	defer session.CloseWithError(0, "sink done")

	if err := sendHandshake(session, *userID, *targetID); err != nil {
		log.Fatalf("[client-sink] handshake failed: %v", err)
	}
	log.Printf("[client-sink] handshake sent: user_id=%s target_id=%s", *userID, *targetID)
	log.Printf("[client-sink] waiting for RTP datagrams...")

	received := 0
	malformed := 0
	frames := 0
	lastMarker := false
	start := time.Now()

	for {
		ctx, cancel := context.WithTimeout(context.Background(), *idleTimeout)
		datagram, err := session.ReceiveDatagram(ctx)
		cancel()
		if err != nil {
			log.Printf("[client-sink] stream finished (%v)", err)
			break
		}

		var pkt rtp.Packet
		if err := pkt.Unmarshal(datagram); err != nil {
			malformed++
			continue
		}

		received++
		if pkt.Marker && !lastMarker {
			frames++
		}
		lastMarker = pkt.Marker
	}

	log.Printf(
		"[client-sink] finished: received=%d malformed=%d frames=%d duration=%s",
		received, malformed, frames, time.Since(start),
	)
}

func sendHandshake(session *webtransport.Session, userID, targetID string) error {
	stream, err := session.OpenStreamSync(context.Background())
	if err != nil {
		return err
	}
	defer stream.Close()

	data, err := json.Marshal(relay.Handshake{UserID: userID, TargetID: targetID})
	if err != nil {
		return err
	}

	_, err = stream.Write(data)
	return err
}
