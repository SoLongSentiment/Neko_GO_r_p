package main

import (
	"context"
	"log"
	"net"

	rt "realtime-platform"
)

func main() {
	cfg := rt.DefaultConfig()
	server := rt.New(cfg)
	defer server.Close()

	listener, err := net.Listen("tcp", cfg.TCPAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	log.Printf("starting realtime platform tcp=%s workers=%d max_workers=%d queue=%d", cfg.TCPAddr, cfg.ActionWorkers, cfg.MaxActionWorkers, cfg.ActionQueueSize)
	if err := server.Serve(context.Background(), listener); err != nil {
		log.Fatal(err)
	}
}
