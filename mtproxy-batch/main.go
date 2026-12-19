package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
)

type Candidate struct {
	Channel string `json:"channel"`
	Server  string `json:"server"`
	Port    int    `json:"port"`
	Secret  string `json:"secret"`
	Date    string `json:"date"`
	Link    string `json:"link"`
	OK      bool   `json:"ok"`
	Latency int64  `json:"latency_ms,omitempty"`
	Error   string `json:"error,omitempty"`
	Country string `json:"country,omitempty"`
	ThisDC  int    `json:"this_dc,omitempty"`
}

// dialViaHTTPProxy tunnels TCP through the egress HTTP proxy from the
// environment (HTTPS_PROXY / https_proxy), so the MTProxy handshake itself
// is still end-to-end with the MTProxy server.
func dialViaHTTPProxy(ctx context.Context, network, addr string) (net.Conn, error) {
	proxyURL := os.Getenv("HTTPS_PROXY")
	if proxyURL == "" {
		proxyURL = os.Getenv("https_proxy")
	}
	if proxyURL == "" {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	u, err := url.Parse(proxyURL)
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", addr, addr)
	if u.User != nil {
		user := u.User.Username()
		pass, _ := u.User.Password()
		auth := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
		fmt.Fprintf(&b, "Proxy-Authorization: Basic %s\r\n", auth)
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	status, err := br.ReadString('\n')
	if err != nil {
		conn.Close()
		return nil, err
	}
	if !strings.Contains(status, " 200") {
		conn.Close()
		return nil, fmt.Errorf("proxy CONNECT failed: %s", strings.TrimSpace(status))
	}
	// Consume headers until blank line.
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			conn.Close()
			return nil, err
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	_ = conn.SetDeadline(time.Time{})
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func decodeSecret(s string) ([]byte, error) {
	if b, err := hex.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.URLEncoding.DecodeString(s)
}

func testOne(c Candidate) Candidate {
	c.OK = false
	c.Latency = 0
	c.ThisDC = 0
	c.Country = ""
	c.Error = ""
	secret, err := decodeSecret(c.Secret)
	if err != nil {
		c.Error = "bad secret"
		return c
	}
	addr := net.JoinHostPort(c.Server, fmt.Sprint(c.Port))
	resolver, err := dcs.MTProxy(addr, secret, dcs.MTProxyOptions{Dial: dialViaHTTPProxy})
	if err != nil {
		c.Error = err.Error()
		return c
	}
	client := telegram.NewClient(telegram.TestAppID, telegram.TestAppHash, telegram.Options{
		Resolver: resolver,
	})
	timeoutSec := 25
	if v, err := strconv.Atoi(os.Getenv("TIMEOUT_SEC")); err == nil && v > 0 {
		timeoutSec = v
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutSec)*time.Second)
	defer cancel()
	start := time.Now()
	err = client.Run(ctx, func(ctx context.Context) error {
		dc, err := client.API().HelpGetNearestDC(ctx)
		if err != nil {
			return err
		}
		c.Country = dc.Country
		c.ThisDC = dc.ThisDC
		return nil
	})
	if err == nil && c.ThisDC == 0 {
		err = fmt.Errorf("no DC response (timeout or empty)")
	}
	if err != nil {
		c.Error = err.Error()
		if len(c.Error) > 160 {
			c.Error = c.Error[:160]
		}
		return c
	}
	c.OK = true
	c.Latency = time.Since(start).Milliseconds()
	return c
}

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var candidates []Candidate
	if err := json.Unmarshal(data, &candidates); err != nil {
		panic(err)
	}
	results := make([]Candidate, len(candidates))
	conc := 2
	if v, err := strconv.Atoi(os.Getenv("CONCURRENCY")); err == nil && v > 0 {
		conc = v
	}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	for i, c := range candidates {
		wg.Add(1)
		go func(i int, c Candidate) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			r := testOne(c)
			results[i] = r
			if r.OK {
				fmt.Printf("OK @%s %s:%d %dms dc=%d %s\n", r.Channel, r.Server, r.Port, r.Latency, r.ThisDC, r.Country)
			} else {
				fmt.Printf("FAIL @%s %s:%d %s\n", r.Channel, r.Server, r.Port, r.Error)
			}
		}(i, c)
	}
	wg.Wait()
	ok := []Candidate{}
	for _, r := range results {
		if r.OK {
			ok = append(ok, r)
		}
	}
	sort.Slice(ok, func(i, j int) bool { return ok[i].Latency < ok[j].Latency })
	fmt.Printf("OK_COUNT %d/%d\n", len(ok), len(results))
	out, _ := json.MarshalIndent(results, "", "  ")
	_ = os.WriteFile(os.Args[2], out, 0o600)
	for _, r := range ok {
		fmt.Printf("BEST @%s %dms %s\n", r.Channel, r.Latency, r.Link)
	}
}
