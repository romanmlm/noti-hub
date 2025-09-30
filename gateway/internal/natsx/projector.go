package natsx

import (
	"context"
	"encoding/json"
	"fmt"
	"gateway/internal/telemetry"
	"time"

	"github.com/nats-io/nats.go"
)

// StartProjector subscribes to "<prefix>.*" and updates the cache with latest values.
// It returns a cancel function that stops the projector.
func StartProjector(ctx context.Context, nc *nats.Conn, prefix string, cache *telemetry.Cache) (func(), error) {
	subject := fmt.Sprintf("%s.*", prefix)
	msgCh := make(chan *nats.Msg, 256)

	sub, err := nc.ChanSubscribe(subject, msgCh)
	if err != nil {
		return nil, err
	}

	stop := make(chan struct{})
	go func() {
		defer func() { _ = sub.Unsubscribe() }()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case m, ok := <-msgCh:
				if !ok || m == nil {
					return
				}
				var it telemetry.Item
				if err := json.Unmarshal(m.Data, &it); err != nil {
					continue
				}
				if it.Ts.IsZero() {
					it.Ts = time.Now().UTC()
				}
				cache.Set(it)
			}
		}
	}()

	return func() { close(stop) }, nil
}
