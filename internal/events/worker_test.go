package events

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPublicAddress(t *testing.T) {
	for _, address := range []string{"127.0.0.1", "10.0.0.1", "169.254.169.254", "100.64.1.1", "192.168.1.1", "::1", "::ffff:127.0.0.1", "fc00::1", "64:ff9b::a00:1", "2002:a00:1::", "198.18.0.1"} {
		if publicAddress(netip.MustParseAddr(address)) {
			t.Errorf("allowed restricted IP %s", address)
		}
	}
	for _, address := range []string{"8.8.8.8", "2606:4700:4700::1111"} {
		if !publicAddress(netip.MustParseAddr(address)) {
			t.Errorf("blocked public IP %s", address)
		}
	}
}

func TestWorkerDeliveryAndRetries(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	s := NewMemoryStore()
	if err := s.CreateDestination(ctx, Destination{ID: "d", TenantID: "t", Name: "test", URL: "https://example.test/hook", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWithOutbox(ctx, Event{ID: "e", TenantID: "t", Type: "demo", Data: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	status := 503
	secret := strings.Repeat("a", 32)
	var deliveryID string
	client := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		id := r.Header.Get("Idempotency-Key")
		if deliveryID != "" && id != deliveryID {
			t.Fatal("delivery ID changed during retry")
		}
		deliveryID = id
		key := hmac.New(sha256.New, []byte(secret))
		key.Write([]byte("d"))
		mac := hmac.New(sha256.New, key.Sum(nil))
		mac.Write([]byte(r.Header.Get("X-Hookforge-Timestamp") + "." + id + "."))
		mac.Write(body)
		if r.Header.Get("X-Hookforge-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			t.Fatal("invalid signature")
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	w := Worker{Store: s, Client: client, Secret: secret}
	for i := 1; i <= MaxAttempts; i++ {
		worked, err := w.Process(ctx)
		if err != nil || !worked {
			t.Fatalf("process %d: %v %v", i, worked, err)
		}
		d := s.PendingDeliveries()[0]
		if d.Attempts != i {
			t.Fatalf("attempts=%d", d.Attempts)
		}
		if i < MaxAttempts {
			if d.Status != "pending" || !d.AvailableAt.After(time.Now()) {
				t.Fatalf("retry not scheduled: %+v", d)
			}
			s.mu.Lock()
			d.AvailableAt = time.Now().Add(-time.Second)
			s.deliveries[d.ID] = d
			s.mu.Unlock()
		} else if d.Status != "dead" {
			t.Fatalf("expected dead letter: %+v", d)
		}
	}
	// A new event succeeds on a 2xx response.
	status = 204
	deliveryID = ""
	if err := s.CreateWithOutbox(ctx, Event{ID: "success", TenantID: "t", Type: "demo", Data: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if worked, err := w.Process(ctx); err != nil || !worked {
		t.Fatalf("success: %v %v", worked, err)
	}
	for _, d := range s.PendingDeliveries() {
		if d.EventID == "success" && d.Status != "delivered" {
			t.Fatalf("expected delivered: %+v", d)
		}
	}
}

func TestWorkerRejectsUnsafeURL(t *testing.T) {
	w := Worker{Client: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("unsafe request reached transport")
		return nil, nil
	})}}
	for _, url := range []string{"http://example.test", "https://example.test:8443", "https://user:password@example.test"} {
		if reason := w.send(context.Background(), Job{URL: url, Event: Event{Data: []byte("{}")}}); reason == "" {
			t.Fatalf("accepted unsafe URL %s", url)
		}
	}
}
