package main

import (
	"log"
	"noti-hub/internal/pub"
)

func main() {
	cfg := pub.ParseFlags()
	if err := pub.Run(cfg); err != nil {
		log.Fatalf("publisher exited with error: %v", err)
	}
}
