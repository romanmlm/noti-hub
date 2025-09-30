package main

import (
	"context"
	"gateway/graph"
	"gateway/graph/generated"
	"gateway/internal/natsx"
	"gateway/internal/telemetry"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
	"github.com/rs/cors"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	natsURL := getenv("NATS_URL", "nats://127.0.0.1:4222")
	prefix := getenv("SUBJECT_PREFIX", "telemetry")
	addr := getenv("ADDR", ":8080")

	// Connect to NATS with reconnects
	nc, err := nats.Connect(natsURL,
		nats.Name("gateway"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, e error) {
			log.Printf("nats disconnected: %v", e)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Printf("nats reconnected: %s", nc.ConnectedUrl())
		}),
	)
	if err != nil {
		log.Fatalf("nats connect: %v", err)
	}
	defer nc.Drain()

	cache := telemetry.NewCache()

	// Start projector to keep "latest" snapshot per feed.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := natsx.StartProjector(ctx, nc, prefix, cache)
	if err != nil {
		log.Fatalf("projector: %v", err)
	}
	defer stop()

	// Build GraphQL server
	res := &graph.Resolver{
		Nats:          nc,
		SubjectPrefix: prefix,
		Cache:         cache,
	}
	srv := handler.New(generated.NewExecutableSchema(generated.Config{Resolvers: res}))

	// Enable HTTP + WebSocket transports
	srv.AddTransport(transport.Options{})
	srv.AddTransport(transport.GET{})
	srv.AddTransport(transport.POST{})
	srv.AddTransport(transport.Websocket{
		KeepAlivePingInterval: 10 * time.Second,
		InitFunc:              nil, // could auth here later
		Upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	})

	// Introspection on, because you’re debugging this locally
	srv.Use(extension.Introspection{})

	// CORS: permissive for dev. In prod, specify origins like a responsible adult.
	c := cors.New(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders:   []string{"Content-Type", "Authorization"},
		AllowCredentials: true,
	})

	mux := http.NewServeMux()
	mux.Handle("/graphql", c.Handler(srv))
	mux.Handle("/", playground.Handler("GraphQL Playground", "/graphql"))

	log.Printf("gateway listening on %s (GraphQL at /graphql)", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("http server: %v", err)
	}
}
