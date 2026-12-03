package main

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

var errEgressDenied = errors.New("destination not allowed")

// Ranges that are not loopback, private or link-local, yet still don't lead to the
// public internet or tunnel to an address that might not.
var nonPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

func isPublicAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsUnspecified() || addr.IsLoopback() || addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsMulticast() {
		return false
	}
	for _, prefix := range nonPublicPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

// egress is the only way the worker talks to the network. The URLs it is given come from
// Discourse, but a worker usually sits next to services that Discourse must not be able
// to make it reach.
type egress struct {
	client       *http.Client
	allowedHosts map[string]bool
}

func newEgress(allowPrivateNetworks bool, allowedHosts []string) *egress {
	e := &egress{allowedHosts: map[string]bool{}}
	for _, host := range allowedHosts {
		if host = strings.ToLower(strings.TrimSpace(host)); host != "" {
			e.allowedHosts[host] = true
		}
	}

	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	if !allowPrivateNetworks {
		// Checked on the address being connected to, so a name that resolves to an
		// internal address is refused as well, on every redirect.
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			addrPort, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("%w: %s", errEgressDenied, address)
			}
			if !isPublicAddr(addrPort.Addr()) {
				return fmt.Errorf("%w: %s is not a public address", errEgressDenied, addrPort.Addr())
			}
			return nil
		}
	}

	e.client = &http.Client{
		Transport: &http.Transport{
			// A proxy would be the address checked above, instead of the destination.
			Proxy:                 nil,
			DialContext:           dialer.DialContext,
			TLSHandshakeTimeout:   15 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
			IdleConnTimeout:       90 * time.Second,
			MaxIdleConnsPerHost:   8,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("stopped after 5 redirects")
			}
			return e.check(req.URL)
		},
	}
	return e
}

func (e *egress) check(u *url.URL) error {
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%w: scheme %q", errEgressDenied, u.Scheme)
	}
	if len(e.allowedHosts) > 0 && !e.allowedHosts[strings.ToLower(u.Hostname())] {
		return fmt.Errorf("%w: host %q is not in TRANSCODER_ALLOWED_HOSTS", errEgressDenied, u.Hostname())
	}
	return nil
}

func (e *egress) do(req *http.Request) (*http.Response, error) {
	if err := e.check(req.URL); err != nil {
		return nil, err
	}
	return e.client.Do(req)
}
