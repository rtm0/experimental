package main

import (
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

var (
	addr = flag.String("addr", "127.0.0.1:12345", "the IP address and the port to listen for incoming TCP connections")
)

func main() {
	flag.Parse()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	l, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("could not start listening", "addr", *addr, "error", err)
		os.Exit(1)
	}
	logger.Info("started listening", "addr", l.Addr())

	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	// Start accepting connections.
	wg.Go(func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			logger.Info("accepted connection", "local_addr", conn.LocalAddr(), "remove_addr", conn.RemoteAddr())

			wg.Go(func() {
				Echo(logger, conn, stopCh)
			})
		}
	})

	// Wait until SIGINT or SIGTERM is received.
	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, os.Interrupt, syscall.SIGTERM)
	<-signalCh

	// Stop accepting connections.
	if err := l.Close(); err != nil {
		logger.Warn("could not stop listening, exiting ungracefully", "error", err)
		os.Exit(1)
	}

	// Wait until all existing connections are closed.
	close(stopCh)
	wg.Wait()

	logger.Info("server stopped gracefully")
}

func Echo(logger *slog.Logger, conn net.Conn, stopCh <-chan struct{}) {
	addrLocal := conn.LocalAddr()
	addrRemote := conn.RemoteAddr()
	doneCh := make(chan error)

	go func() {
		_, err := io.Copy(conn, conn)
		doneCh <- err
	}()

	select {
	case <-stopCh:
	case err := <-doneCh:
		if err != nil {
			logger.Error("could not echo", "error", err)
		}
	}

	if err := conn.Close(); err != nil {
		logger.Warn("could not close connection", "local_addr", addrLocal, "remove_addr", addrRemote, "error", err)
	} else {
		logger.Info("closed connection", "local_addr", addrLocal, "remove_addr", addrRemote)
	}
}
