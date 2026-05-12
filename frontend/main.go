package main

import (
	"io"
	"log"
	"net/http"
	"strings"
)

const authBackend = "http://localhost:8081"

func main() {
	// API proxy: forward /api/* to auth service
	http.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		proxyReq, err := http.NewRequest(r.Method, authBackend+r.URL.String(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		proxyReq.Header = r.Header.Clone()

		resp, err := http.DefaultClient.Do(proxyReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()

		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	})

	// Serve static files
	fs := http.FileServer(http.Dir("."))
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			return // handled above
		}
		fs.ServeHTTP(w, r)
	})

	log.Println("Frontend running at http://localhost:4000")
	log.Println("API proxy: /api/* -> " + authBackend)
	log.Println("WebSocket: connect directly to ws://localhost:8082/ws")
	if err := http.ListenAndServe(":4000", nil); err != nil {
		log.Fatal(err)
	}
}
