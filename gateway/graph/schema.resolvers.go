package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"gateway/graph/generated"
	"gateway/graph/model"
	"gateway/internal/telemetry"
	"time"

	"github.com/nats-io/nats.go"
)

func (r *Resolver) Query() generated.QueryResolver {
	return &queryResolver{r}
}

func (r *Resolver) Subscription() generated.SubscriptionResolver {
	return &subscriptionResolver{r}
}

type queryResolver struct{ *Resolver }
type subscriptionResolver struct{ *Resolver }

func (q *queryResolver) Latest(ctx context.Context, feed string) (*model.Telemetry, error) {
	if it, ok := q.Cache.Get(feed); ok {
		return &model.Telemetry{
			Feed:  it.Feed,
			Value: it.Value,
			Ts:    it.Ts,
		}, nil
	}
	return nil, nil
}

func (q *queryResolver) Feeds(ctx context.Context) ([]string, error) {
	return q.Cache.Feeds(), nil
}

func (s *subscriptionResolver) Telemetry(ctx context.Context, feed string) (<-chan *model.Telemetry, error) {
	out := make(chan *model.Telemetry, 32)

	subject := fmt.Sprintf("%s.%s", s.SubjectPrefix, feed)

	// Send the latest snapshot immediately if we have it.
	if it, ok := s.Cache.Get(feed); ok {
		select {
		case out <- &model.Telemetry{Feed: it.Feed, Value: it.Value, Ts: it.Ts}:
		default:
			// channel is full; not the end of the world
		}
	}

	// Use a channel-based NATS subscription to stream new values.
	msgCh := make(chan *nats.Msg, 128)
	sub, err := s.Nats.ChanSubscribe(subject, msgCh)
	if err != nil {
		close(out)
		return nil, err
	}

	// Ensure we clean up on context cancellation.
	go func() {
		defer func() {
			_ = sub.Unsubscribe()
			close(out)
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case m, ok := <-msgCh:
				if !ok || m == nil {
					return
				}
				var t telemetry.Item
				if err := json.Unmarshal(m.Data, &t); err != nil {
					continue
				}
				// Fill defaults just in case publishers omit fields.
				if t.Feed == "" {
					t.Feed = feed
				}
				if t.Ts.IsZero() {
					t.Ts = time.Now().UTC()
				}
				// Update cache and emit downstream.
				s.Cache.Set(t)
				select {
				case out <- &model.Telemetry{Feed: t.Feed, Value: t.Value, Ts: t.Ts}:
				default:
					// Backpressure: drop if slow client. You can buffer more if you enjoy risk.
				}
			}
		}
	}()

	return out, nil
}
