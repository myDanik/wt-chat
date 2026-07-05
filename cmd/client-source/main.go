package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"log"
	"time"

	"github.com/quic-go/webtransport-go"

	"WTPractice/internal/media"
	"WTPractice/internal/relay"
)

func main() {
	serverURL := flag.String("server", "https://127.0.0.1:4433/wt", "WebTransport endpoint сервера")
	userID := flag.String("user", "source", "идентификатор текущего клиента")
	targetID := flag.String("target", "sink", "идентификатор клиента-получателя")
	file := flag.String("file", "output.h264", "путь к видеофайлу (h264 в контейнере mp4)")
	pace := flag.Duration("pace", 2*time.Millisecond, "пауза между отправкой отдельных RTP-пакетов (0 — без ограничения скорости отправки)")
	flag.Parse()

	packets, err := media.PacketizeFile(*file)
	if err != nil {
		log.Fatalf("[client-source] failed to packetize file: %v", err)
	}
	log.Printf("[client-source] prepared %d RTP packets from %s", len(packets), *file)

	dialer := webtransport.Dialer{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h3"}},
	}
	defer dialer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, session, err := dialer.Dial(ctx, *serverURL, nil)
	if err != nil {
		log.Fatalf("[client-source] failed to dial WebTransport session: %v", err)
	}
	defer session.CloseWithError(0, "source done")

	if err := sendHandshake(session, *userID, *targetID); err != nil {
		log.Fatalf("[client-source] handshake failed: %v", err)
	}
	log.Printf("[client-source] handshake sent: user_id=%s target_id=%s", *userID, *targetID)

	start := time.Now()
	sent := 0
	for _, pkt := range packets {
		if err := session.SendDatagram(pkt); err != nil {
			log.Printf("[client-source] send failed after %d packets: %v", sent, err)
			break
		}
		sent++

		if *pace > 0 {
			time.Sleep(*pace)
		}
	}

	log.Printf("[client-source] sent %d/%d packets in %s (pace=%s)", sent, len(packets), time.Since(start), *pace)

	time.Sleep(500 * time.Millisecond)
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
