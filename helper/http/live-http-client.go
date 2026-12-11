package http

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"time"
)

const TCPNetwork string = "tcp"

func DoHTTPOverTCP(ctx context.Context, transport *http.Transport, req *http.Request, timeout time.Duration) (*http.Response, error) {
	conn, err := transport.DialContext(ctx, TCPNetwork, req.URL.Host)
	if err != nil {
		return nil, err
	}

	// bound the whole exchange (TLS handshake, request write, response read)
	// with a wall-clock deadline derived from timeout; set BEFORE the
	// handshake, so the handshake is bounded by it too and not only by ctx
	if err = conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	// DialContext is the plaintext dialer: the transport's TLS configuration
	// is applied only here, so an https DSN would otherwise send the
	// credentials in clear over the wire.
	if req.URL.Scheme == "https" {
		tlsConf := transport.TLSClientConfig
		if tlsConf == nil {
			tlsConf = &tls.Config{MinVersion: tls.VersionTLS12}
		} else {
			tlsConf = tlsConf.Clone()
		}

		if tlsConf.ServerName == "" {
			tlsConf.ServerName = req.URL.Hostname()
		}

		tlsConn := tls.Client(conn, tlsConf)
		if err = tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}

		conn = tlsConn
	}

	// every error return below closes conn: a failed progress-check query
	// must not leak its fd. There is no defer, because on success conn keeps
	// streaming the response body for the caller.
	err = req.Write(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	var backup_buf bytes.Buffer
	reader := bufio.NewReader(io.TeeReader(conn, &backup_buf))

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				fake_body_delimer := bytes.NewBuffer([]byte{'\r', '\n', '\r', '\n'})

				resp, err := http.ReadResponse(bufio.NewReader(io.MultiReader(&backup_buf, fake_body_delimer)), nil)
				// the response headers are already parsed into resp.Header;
				// the caller reads the progress stats from them, not from the
				// body, so closing conn here is safe
				_ = conn.Close()
				if err != nil {
					return nil, err
				}

				return resp, netErr
			}

			_ = conn.Close()
			return nil, err
		}

		if line == "\r\n" {
			break
		}
	}

	full_resp_stream := io.MultiReader(&backup_buf, conn)
	resp, err := http.ReadResponse(bufio.NewReader(full_resp_stream), nil)
	if err != nil {
		// ReadResponse returns a nil resp on error, so the caller cannot use
		// it: do not leak the conn
		_ = conn.Close()
	}

	return resp, err
}
