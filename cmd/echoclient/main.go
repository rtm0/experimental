package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

var (
	addr   = flag.String("addr", "127.0.0.1:12345", "echo server host:port")
	period = flag.Duration("period", 1*time.Second, "how often to send the message")
	msg    = flag.String("msg", "hello", "the message to send")
)

func main() {
	flag.Parse()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		logger.Error("could not dial", "error", err)
		os.Exit(1)
	}
	logger.Info("established connection", "local_addr", conn.LocalAddr(), "remote_addr", conn.RemoteAddr())

	stopCh := make(chan struct{})
	doneCh := make(chan error)
	go func() {
		doneCh <- echo(conn, *msg, *period, stopCh)
	}()

	// Wait until SIGINT or SIGTERM is received.
	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, os.Interrupt, syscall.SIGTERM)
	select {
	case <-signalCh:
		close(stopCh)
		err = <-doneCh
	case err = <-doneCh:
	}

	if err != nil {
		logger.Error("could not echo", "error", err)
	}

	if err := conn.Close(); err != nil {
		logger.Warn("could not close connection", "local_addr", conn.LocalAddr(), "remote_addr", conn.RemoteAddr(), "error", err)
	} else {
		logger.Info("closed connection", "local_addr", conn.LocalAddr(), "remote_addr", conn.RemoteAddr())
	}
}

func echo(conn net.Conn, msg string, period time.Duration, stopCh <-chan struct{}) error {
	var (
		wantLen  = len(msg)
		wantData = []byte(msg)
		gotData  = make([]byte, wantLen)
		gotLen   int
		err      error
	)

	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return nil
		case <-ticker.C:
			gotLen, err = conn.Write(wantData)
			if err != nil {
				return fmt.Errorf("could not send message: %w", err)
			}
			if gotLen != wantLen {
				return fmt.Errorf("unexpected number of sent bytes: got %d, want %d", gotLen, wantLen)
			}

			gotLen, err = conn.Read(gotData)
			if err != nil {
				return fmt.Errorf("could not read message: %w", err)
			}
			if gotLen != wantLen {
				return fmt.Errorf("unexpected number of received bytes: got %d, want %d", gotLen, wantLen)
			}
			if got, want := string(gotData), msg; got != want {
				return fmt.Errorf("unexpected received message: got %q, want %q", got, want)
			}
		}
	}
}
