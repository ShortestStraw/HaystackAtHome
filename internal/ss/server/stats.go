package server

import (
	"context"
	"log/slog"
	"net"

	"google.golang.org/grpc/stats"
)

type connAddrKey struct{}

// connLogger implements stats.Handler to log connection and RPC lifecycle events.
type connLogger struct {
	log *slog.Logger
}

func (h *connLogger) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	return context.WithValue(ctx, connAddrKey{}, info.RemoteAddr)
}

func (h *connLogger) HandleConn(ctx context.Context, s stats.ConnStats) {
	if h.log == nil {
		return
	}
	addr, _ := ctx.Value(connAddrKey{}).(net.Addr)
	remote := "<unknown>"
	if addr != nil {
		remote = addr.String()
	}
	switch s.(type) {
	case *stats.ConnBegin:
		h.log.Info("client connected", "remote", remote)
	case *stats.ConnEnd:
		h.log.Info("client disconnected", "remote", remote)
	}
}

func (h *connLogger) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return ctx
}

func (h *connLogger) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if h.log == nil {
		return
	}
	switch rs := s.(type) {
	case *stats.Begin:
		h.log.Debug("rpc begin", "client_stream", rs.IsClientStream, "server_stream", rs.IsServerStream)
	case *stats.End:
		if rs.Error != nil {
			h.log.Debug("rpc end", "error", rs.Error)
		} else {
			h.log.Debug("rpc end")
		}
	}
}
