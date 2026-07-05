Прототип передачи RTP-медиапотока поверх WebTransport datagrams (QUIC / HTTP/3).
Сервер работает как relay: пересылает datagram от одного клиента другому, не разбирая RTP-payload.

## Структура

```
/cmd
  /server         — HTTP/3 + WebTransport сервер, relay между клиентами
  /client-source  — читает файл, пакетизирует в RTP, шлёт datagram'ами
  /client-sink    — принимает datagram'ы, разбирает RTP
/internal
  /media    — упаковка файла в RTP (pion/rtp Packetizer)
  /relay    — реестр сессий + пересылка datagram
  /wtutil   — самоподписанный TLS-сертификат
```

## Запуск

```bash
go run ./cmd/server

# в другом терминале — сначала приёмник
go run ./cmd/client-sink -user sink -target source

# затем источник
go run ./cmd/client-source -user source -target sink -file video.h264
```

Флаг `-pace` в `client-source` задаёт паузу между отправкой пакетов (по умолчанию 2ms) — без неё при большом файле датаграммы могут теряться из-за переполнения буфера отправки.

## Стек

Go, quic-go, webtransport-go, chi, pion/rtp.
