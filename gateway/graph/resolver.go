package graph

import (
	"gateway/internal/telemetry"
	"github.com/nats-io/nats.go"
)

// Resolver wires dependencies into gql resolvers.
type Resolver struct {
	Nats          *nats.Conn
	SubjectPrefix string
	Cache         *telemetry.Cache
}
