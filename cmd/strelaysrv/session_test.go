// Copyright (C) 2026 The Syncthing Authors.

package main

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	syncthingprotocol "github.com/syncthing/syncthing/lib/protocol"
)

func setupSessionTestGlobals(t *testing.T, msgTimeout time.Duration) {
	t.Helper()
	origMsgTimeout := messageTimeout
	origNetTimeout := networkTimeout
	origBufSize := networkBufferSize
	messageTimeout = msgTimeout
	networkTimeout = 5 * time.Second
	networkBufferSize = 4096
	t.Cleanup(func() {
		messageTimeout = origMsgTimeout
		networkTimeout = origNetTimeout
		networkBufferSize = origBufSize
	})
}

func TestSessionAddConnectionImmediateAndConcurrent(t *testing.T) {
	setupSessionTestGlobals(t, 5*time.Second)

	idA := syncthingprotocol.NewDeviceID([]byte("device-a"))
	idB := syncthingprotocol.NewDeviceID([]byte("device-b"))

	// Exercise immediate back-to-back AddConnection before Serve enters its select
	// as well as concurrent joins released simultaneously.
	for round := range 200 {
		ses := newSession(idA, idB, 0, nil)
		if ses == nil {
			t.Fatal("newSession returned nil")
		}

		c0Client, c0Relay := net.Pipe()
		c1Client, c1Relay := net.Pipe()

		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			ses.Serve()
		}()

		var ok0, ok1 bool
		if round%2 == 0 {
			// Deterministic race: call AddConnection immediately after spawning Serve.
			ok0 = ses.AddConnection(c0Relay)
			ok1 = ses.AddConnection(c1Relay)
		} else {
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				ok0 = ses.AddConnection(c0Relay)
			}()
			go func() {
				defer wg.Done()
				<-start
				ok1 = ses.AddConnection(c1Relay)
			}()
			close(start)
			wg.Wait()
		}

		if !ok0 || !ok1 {
			c0Client.Close()
			c1Client.Close()
			ses.CloseConns()
			t.Fatalf("round %d: expected both AddConnection calls to succeed, got ok0=%v ok1=%v", round, ok0, ok1)
		}

		// Verify third join on an already-full session is rejected cleanly without panicking.
		extraClient, extraRelay := net.Pipe()
		if ses.AddConnection(extraRelay) {
			t.Fatalf("round %d: expected third AddConnection to return false", round)
		}
		extraClient.Close()
		extraRelay.Close()

		// Verify proxying actually works between both peers.
		payload := []byte("hello")
		errCh := make(chan error, 1)
		go func() {
			_, err := c0Client.Write(payload)
			errCh <- err
		}()
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(c1Client, buf); err != nil {
			t.Fatalf("round %d: reading proxied payload failed: %v", round, err)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("round %d: writing payload failed: %v", round, err)
		}
		if string(buf) != string(payload) {
			t.Fatalf("round %d: got %q, want %q", round, buf, payload)
		}

		c0Client.Close()
		c1Client.Close()
		<-serveDone
	}
}

func TestSessionAddConnectionAfterCloseOrTimeout(t *testing.T) {
	setupSessionTestGlobals(t, 20*time.Millisecond)

	idA := syncthingprotocol.NewDeviceID([]byte("device-a"))
	idB := syncthingprotocol.NewDeviceID([]byte("device-b"))

	ses := newSession(idA, idB, 0, nil)
	if ses == nil {
		t.Fatal("newSession returned nil")
	}

	c0Client, c0Relay := net.Pipe()
	defer c0Client.Close()
	if !ses.AddConnection(c0Relay) {
		t.Fatal("expected first AddConnection to succeed")
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		ses.Serve()
	}()

	<-serveDone

	// Late second join after Serve timed out and closed must be rejected cleanly.
	c1Client, c1Relay := net.Pipe()
	defer c1Client.Close()
	defer c1Relay.Close()
	if ses.AddConnection(c1Relay) {
		t.Fatal("expected AddConnection after session timeout to return false")
	}

	sessionMut.RLock()
	_, serverPending := pendingSessions[string(ses.serverkey)]
	_, clientPending := pendingSessions[string(ses.clientkey)]
	sessionMut.RUnlock()
	if serverPending || clientPending {
		t.Fatal("expected timed-out session keys to be removed from pendingSessions")
	}
}
