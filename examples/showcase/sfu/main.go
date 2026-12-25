package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	sfuAAddr := flag.String("sfu-a", "127.0.0.1:14543", "sfu-a QUIC+TLS/TCP+WSS listen address")
	sfuBAddr := flag.String("sfu-b", "127.0.0.1:14544", "sfu-b QUIC+TLS/TCP+WSS listen address")
	sfuCAddr := flag.String("sfu-c", "127.0.0.1:14547", "sfu-c QUIC+TLS/TCP+WSS listen address (optional)")
	controlAddr := flag.String("control", "127.0.0.1:14545", "control HTTP listen address")
	callCID := flag.String("call-cid", defaultCallCID, "showcase call CID")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	ca, err := newDevCA(*sfuAAddr, *sfuBAddr, *sfuCAddr)
	if err != nil {
		slog.Error("init dev CA failed", "err", err)
		os.Exit(1)
	}

	hub, err := NewHub(*callCID, *sfuAAddr, *sfuBAddr, ca, *sfuCAddr)
	if err != nil {
		slog.Error("start dual SFU hub failed", "err", err)
		os.Exit(1)
	}
	defer hub.Close()

	ctrlLn, err := net.Listen("tcp", *controlAddr)
	if err != nil {
		slog.Error("listen control HTTP failed", "addr", *controlAddr, "err", err)
		os.Exit(1)
	}
	ctrlSrv := &http.Server{
		Handler:           newControlHandler(hub, ca),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := ctrlSrv.Serve(ctrlLn); err != nil && err != http.ErrServerClosed {
			slog.Error("control HTTP serve error", "err", err)
		}
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = ctrlSrv.Shutdown(shutCtx)
		cancel()
	}()

	joinCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	aria, err := StartAriaPeer(joinCtx, hub.Node("sfu-a").Addr(), *callCID, ca, hub)
	cancel()
	if err != nil {
		slog.Error("start aria peer failed", "err", err)
		os.Exit(1)
	}
	defer aria.Close()

	args := []any{
		"call_cid", *callCID,
		"sfu_a", hub.Node("sfu-a").Addr(),
		"sfu_b", hub.Node("sfu-b").Addr(),
		"control", "http://" + ctrlLn.Addr().String(),
		"aria_session", aria.SessionID(),
	}
	if n := hub.Node("sfu-c"); n != nil {
		args = append(args, "sfu_c", n.Addr())
	}
	slog.Info("PiccoloRTC multi-node micro-SFU showcase ready", args...)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	slog.Info("shutting down showcase")
}
