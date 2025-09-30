package main

import (
	"context"
	"embed"
	"errors"
	"io"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const rootDir = "web"

// Embed the built UI (produced by Vite) into the binary.
//
//go:embed web
var embedded embed.FS

func main() {
	addr := getenv("ADDR", ":8081")

	// Vite will output into ./web relative to repo dir; our embed path uses rootDir because this file sits in cmd/ui/.
	// Strip to a fs that starts at /web so URLs map cleanly.
	web, err := fs.Sub(embedded, rootDir)
	if err != nil {
		// If pathing changes, panic loudly now rather than at 2 a.m.
		log.Fatalf("embed FS sub(web) failed: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/", spaHandler(web))

	srv := &http.Server{
		Addr:              addr,
		Handler:           withCommonHeaders(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Graceful shutdown
	idleConnsClosed := make(chan struct{})
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
		log.Printf("shutdown signal received")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		close(idleConnsClosed)
	}()

	log.Printf("UI server listening on %s", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("listen: %v", err)
	}
	<-idleConnsClosed
}

func withCommonHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Minimal security headers; adjust for your needs.
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

// spaHandler serves static assets and falls back to index.html for client-routed paths.
func spaHandler(root fs.FS) http.Handler {
	fileSrv := http.FileServer(http.FS(root))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clean := path.Clean("/" + r.URL.Path)
		if clean == "/" {
			serveIndex(w, root)
			return
		}

		// Try serving a static file
		f, err := root.Open(strings.TrimPrefix(clean, "/"))
		if err == nil {
			defer f.Close()
			// If it's a directory, fall back to index for SPA
			if info, _ := f.Stat(); info != nil && info.IsDir() {
				serveIndex(w, root)
				return
			}
			// Set content-type and caching for hashed assets
			ext := filepath.Ext(clean)
			if ctype := mime.TypeByExtension(ext); ctype != "" {
				w.Header().Set("Content-Type", ctype)
			}
			if isHashedAsset(clean) {
				// Long cache for immutable fingerprinted files
				w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			} else {
				w.Header().Set("Cache-Control", "no-cache")
			}
			fileSrv.ServeHTTP(w, r)
			return
		}

		// Not a real file -> SPA route
		serveIndex(w, root)
	})
}

func serveIndex(w http.ResponseWriter, root fs.FS) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	f, err := root.Open("index.html")
	if err != nil {
		http.Error(w, "index not found", http.StatusInternalServerError)
		return
	}
	defer f.Close()
	_, _ = io.Copy(w, f)
}

func isHashedAsset(p string) bool {
	// crude but effective: vite names assets like foo.abc12345.js
	base := filepath.Base(p)
	parts := strings.Split(base, ".")
	if len(parts) < 3 {
		return false
	}
	hash := parts[len(parts)-2]
	return len(hash) >= 8 // looks like a fingerprint
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
