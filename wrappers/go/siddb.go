// Package siddb provides a single-file zero-dependency Go wrapper for SidDB (:9090).
package siddb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	magic0  byte = 'S'
	magic1  byte = 'D'
	version byte = 1

	opPing  byte = 0x01
	opAuth  byte = 0x02
	opPut   byte = 0x03
	opGet   byte = 0x04
	opDel   byte = 0x05
	opScan  byte = 0x07
	opError byte = 0x7f
)

type Client struct {
	mu        sync.Mutex
	conn      net.Conn
	namespace string
	reqID     uint32
}

func Connect(rawURI string) (*Client, error) {
	if !strings.Contains(rawURI, "://") {
		rawURI = "siddb://" + rawURI
	}
	u, err := url.Parse(rawURI)
	if err != nil {
		return nil, err
	}
	host := u.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		port = "9090"
	}
	token := ""
	if u.User != nil {
		if pw, ok := u.User.Password(); ok {
			token = pw
		} else {
			token = u.User.Username()
		}
	}
	ns := strings.Trim(u.Path, "/")
	if ns == "" {
		ns = "default"
	}

	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &Client{conn: conn, namespace: ns}
	if token != "" {
		var res struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}
		if err := c.rpc(opAuth, map[string]any{"token": token}, &res); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Client) Use(ns string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ns == "" {
		ns = "default"
	}
	c.namespace = ns
}

func (c *Client) Ping() error {
	var res struct {
		Pong bool `json:"pong"`
	}
	if err := c.rpc(opPing, map[string]any{}, &res); err != nil {
		return err
	}
	if !res.Pong {
		return errors.New("unexpected ping response")
	}
	return nil
}

func (c *Client) Put(key, value string) error {
	var res struct {
		OK bool `json:"ok"`
	}
	return c.rpc(opPut, map[string]any{"ns": c.namespace, "key": key, "value": value}, &res)
}

func (c *Client) Get(key string) (string, bool, error) {
	var res struct {
		Found bool    `json:"found"`
		Value *string `json:"value"`
	}
	if err := c.rpc(opGet, map[string]any{"ns": c.namespace, "key": key}, &res); err != nil {
		return "", false, err
	}
	if !res.Found || res.Value == nil {
		return "", false, nil
	}
	return *res.Value, true, nil
}

func (c *Client) Delete(key string) error {
	var res struct {
		OK bool `json:"ok"`
	}
	return c.rpc(opDel, map[string]any{"ns": c.namespace, "key": key}, &res)
}

func (c *Client) Scan(prefix string) (map[string]string, error) {
	var res struct {
		Entries map[string]string `json:"entries"`
	}
	if err := c.rpc(opScan, map[string]any{"ns": c.namespace, "prefix": prefix}, &res); err != nil {
		return nil, err
	}
	if res.Entries == nil {
		res.Entries = map[string]string{}
	}
	return res.Entries, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

func (c *Client) rpc(op byte, payload any, out any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return errors.New("siddb: connection closed")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	c.reqID++
	var hdr [12]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = magic0, magic1, version, op
	binary.BigEndian.PutUint32(hdr[4:8], c.reqID)
	binary.BigEndian.PutUint32(hdr[8:12], uint32(len(body)))

	if _, err := c.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		if _, err := c.conn.Write(body); err != nil {
			return err
		}
	}

	var rhdr [12]byte
	if _, err := io.ReadFull(c.conn, rhdr[:]); err != nil {
		return err
	}
	if rhdr[0] != magic0 || rhdr[1] != magic1 || rhdr[2] != version {
		return errors.New("siddb: invalid response header")
	}
	rlen := binary.BigEndian.Uint32(rhdr[8:12])
	rbuf := make([]byte, rlen)
	if rlen > 0 {
		if _, err := io.ReadFull(c.conn, rbuf); err != nil {
			return err
		}
	}
	var errCheck struct {
		OK    *bool  `json:"ok"`
		Error string `json:"error"`
	}
	_ = json.Unmarshal(rbuf, &errCheck)
	if rhdr[3] == opError || (errCheck.OK != nil && !*errCheck.OK) {
		return fmt.Errorf("siddb: %s", errCheck.Error)
	}
	if out != nil {
		return json.Unmarshal(rbuf, out)
	}
	return nil
}
