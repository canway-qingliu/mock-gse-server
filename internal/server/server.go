package server

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gse-server/internal/config"
	"gse-server/internal/kafkasink"
	"gse-server/internal/protocol"
)

type Server struct {
	cfg  *config.Config
	ln   net.Listener
	wg   sync.WaitGroup
	sink *kafkasink.Sink
}

func New(cfg *config.Config) (*Server, error) {
	if cfg.Server.Transport == "unix" {
		if err := os.RemoveAll(cfg.Server.Address); err != nil {
			return nil, fmt.Errorf("remove stale socket: %w", err)
		}
	}
	ln, err := net.Listen(cfg.Server.Transport, cfg.Server.Address)
	if err != nil {
		return nil, fmt.Errorf("listen %s://%s: %w", cfg.Server.Transport, cfg.Server.Address, err)
	}
	if cfg.Server.Transport == "unix" {
		if err := os.Chmod(cfg.Server.Address, cfg.Server.SocketMode); err != nil {
			slog.Warn("chmod socket", "err", err)
		}
	}

	s := &Server{cfg: cfg, ln: ln}
	if cfg.Kafka.Enabled {
		s.sink = kafkasink.New(&cfg.Kafka)
		slog.Info("kafka sink enabled", "brokers", cfg.Kafka.Brokers, "topic", cfg.Kafka.Topic)
	}
	return s, nil
}

func (s *Server) Close() {
	if s.sink != nil {
		_ = s.sink.Close()
	}
	if s.ln != nil {
		s.ln.Close()
	}
}

func (s *Server) Run() error {
	defer s.ln.Close()
	defer s.Close()

	slog.Info("gse-mock started",
		"transport", s.cfg.Server.Transport,
		"address", s.cfg.Server.Address,
		"agent_ip", s.cfg.Agent.IP,
		"agent_hostname", s.cfg.Agent.Hostname,
		"bizid", s.cfg.Agent.BizID,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		slog.Info("shutting down", "signal", sig.String())
		s.ln.Close()
	}()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				break
			}
			slog.Error("accept failed", "err", err)
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handle(c)
		}(conn)
	}
	s.wg.Wait()
	return nil
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()
	remote := conn.RemoteAddr().String()
	slog.Info("connection opened", "remote", remote)
	defer slog.Info("connection closed", "remote", remote)

	for {
		hdr, body, err := protocol.ParseHeader(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				slog.Debug("read message", "err", err, "remote", remote)
			}
			return
		}

		decoded := ""
		if hdr.MsgType == protocol.MsgTypeGetAgentInfo {
			decoded = prettyJSON(body)
		} else if hdr.MsgType == 9 { // GSE_TYPE_DYNAMIC
			decoded = protocol.ParseDynamicMsg(body)
		}

		slog.Info("recv",
			"type", hdr.MsgType,
			"body_len", hdr.BodyLen,
			"remote", remote,
		)
		if decoded != "" {
			fmt.Fprintf(os.Stderr, "--- decoded (type=%d, len=%d) ---\n%s\n---\n", hdr.MsgType, hdr.BodyLen, decoded)
		}

		// Forward to Kafka (fire-and-forget with timeout)
		if s.sink != nil && decoded != "" {
			go func(payload string) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := s.sink.Publish(ctx, payload); err != nil {
					slog.Error("publish to kafka failed", "err", err)
				}
			}(decoded)
		}

		if hdr.MsgType != protocol.MsgTypeGetAgentInfo {
			continue
		}
		resp, err := s.buildAgentInfo()
		if err != nil {
			slog.Error("marshal agent info", "err", err, "remote", remote)
			continue
		}
		// GseLocalCommandMsg: 8-byte header (MsgType 4B + BodyLen 4B), then body.
		hdrBuf := make([]byte, 8)
		binary.BigEndian.PutUint32(hdrBuf[0:4], protocol.MsgTypeGetAgentInfo)
		binary.BigEndian.PutUint32(hdrBuf[4:8], uint32(len(resp)))
		if _, err := conn.Write(hdrBuf); err != nil {
			slog.Error("write agent info header", "err", err, "remote", remote)
			return
		}
		if _, err := conn.Write(resp); err != nil {
			slog.Error("write agent info body", "err", err, "remote", remote)
			return
		}
		slog.Info("sent agent info", "bytes", len(resp), "remote", remote)
	}
}

func (s *Server) buildAgentInfo() ([]byte, error) {
	a := s.cfg.Agent
	payload := map[string]any{
		"bizid":       a.BizID,
		"cloudid":     a.CloudID,
		"ip":          a.IP,
		"hostname":    a.Hostname,
		"bk_agent_id": a.BKAgentID,
		"bk_host_id":  a.BKHostID,
	}
	for k, v := range a.Extras {
		if _, exists := payload[k]; exists {
			slog.Warn("extras key overrides built-in field, skipped", "key", k)
			continue
		}
		payload[k] = v
	}
	return json.Marshal(payload)
}

func prettyJSON(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return ""
	}
	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return ""
	}
	return string(out)
}
