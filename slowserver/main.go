// Command slowserver is a tiny local server used to exercise the timeout
// path of urlcheck. /slow sleeps for 10s; /ok answers immediately.
//
//	go run ./slowserver      # listens on :9000
package main

import (
	"fmt"
	"log"
	"net/http"
	"time"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
			fmt.Fprintln(w, "finally")
		case <-r.Context().Done():
		}
	})
	log.Println("slowserver listening on :9000 (/ok, /slow)")
	log.Fatal(http.ListenAndServe(":9000", mux))
}
