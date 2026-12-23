package events

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"
)

// Reject special-use ranges, including IPv4-mapped IPv6 and transition networks.
var blockedNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

func publicAddress(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() ||
		(ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip)) {
		return false
	}
	for _, prefix := range blockedNetworks {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// WebhookClient pins connections to validated public DNS results and disables redirects and proxies.
func WebhookClient() *http.Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil {
				return nil, err
			}
			for _, ip := range ips {
				if !publicAddress(ip) {
					return nil, errors.New("destination resolves to a restricted address")
				}
			}
			for _, ip := range ips {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if err == nil {
					return conn, nil
				}
			}
			return nil, errors.New("no reachable public destination")
		},
		MaxIdleConns:        8,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

type Worker struct {
	Store   DeliveryStore
	Client  *http.Client
	Secret  string
	Breaker *CircuitBreaker
}

// Run processes one delivery at a time. PostgreSQL permits multiple workers to claim safely.
func (w Worker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		worked, err := w.Process(ctx)
		if err != nil {
			slog.Warn("delivery processing failed", "error", err)
		}
		if worked && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (w Worker) Process(ctx context.Context) (bool, error) {
	job, ok, err := w.Store.Claim(ctx, time.Now().UTC())
	if err != nil || !ok {
		return false, err
	}
	probe := false
	if w.Breaker != nil {
		allowed, isProbe, next := w.Breaker.allow(job.DestinationID, time.Now().UTC())
		if !allowed {
			store, ok := w.Store.(DeliveryOperations)
			if !ok {
				return true, errors.New("circuit requires delivery operations")
			}
			finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			return true, store.Defer(finishCtx, job, next)
		}
		probe = isProbe
	}
	reason := w.send(ctx, job)
	if w.Breaker != nil {
		w.Breaker.record(job.DestinationID, probe, reason == "", time.Now().UTC())
	}
	status := "delivered"
	next := time.Now().UTC()
	if reason != "" {
		status = "pending"
		next = next.Add(time.Second * time.Duration(1<<uint(job.Attempts)))
		if job.Attempts >= MaxAttempts {
			status = "dead"
		}
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return true, w.Store.Finish(finishCtx, job, status, next, reason)
}

func (w Worker) send(ctx context.Context, job Job) string {
	body, err := json.Marshal(job.Event)
	if err != nil {
		return "invalid event payload"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.URL, bytes.NewReader(body))
	if err != nil || req.URL.User != nil || req.URL.Scheme != "https" || (req.URL.Port() != "" && req.URL.Port() != "443") {
		return "destination must use HTTPS on port 443 without credentials"
	}
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	// Derive an independent signing key for each destination.
	key := hmac.New(sha256.New, []byte(w.Secret))
	key.Write([]byte(job.DestinationID))
	mac := hmac.New(sha256.New, key.Sum(nil))
	mac.Write([]byte(timestamp + "." + job.ID + "."))
	mac.Write(body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", job.ID)
	req.Header.Set("X-Hookforge-Timestamp", timestamp)
	req.Header.Set("X-Hookforge-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	resp, err := w.Client.Do(req)
	if err != nil {
		return "webhook request failed"
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	return ""
}
