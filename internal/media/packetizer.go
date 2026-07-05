package media

import (
	"os"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

const (
	mtu = 1000

	payloadType = 98

	clockRate = 90000

	ssrc = 0x1234ABCD
)

func PacketizeFile(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	packetizer := rtp.NewPacketizer(
		mtu,
		payloadType,
		ssrc,
		&codecs.H264Payloader{},
		rtp.NewRandomSequencer(),
		clockRate,
	)

	const sample = 3000

	packets := packetizer.Packetize(data, sample)

	raw := make([][]byte, 0, len(packets))
	for _, pkt := range packets {
		b, err := pkt.Marshal()
		if err != nil {
			continue
		}
		raw = append(raw, b)
	}

	return raw, nil
}
