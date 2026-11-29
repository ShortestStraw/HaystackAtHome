package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"

	"HaystackAtHome/internal/ss/fatal"
	"HaystackAtHome/internal/ss/models"
	"HaystackAtHome/internal/transport"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Server implements the gRPC SS service and models.Server.
type Server struct {
	transport.UnimplementedSSServer
	svc   models.Service
	cfg   Config
	logg  *slog.Logger
	gs    *grpc.Server
	fatal *fatal.Reporter
}

// New creates gRPC server. Panics in request handlers are recovered and
// reported to @rep as fatal errors (nil @rep: server creates its own reporter).
func New(cfg Config, svc models.Service, logg *slog.Logger, rep *fatal.Reporter) (*Server, error) {
	if svc == nil {
		return nil, models.NewErrInvalidParams("svc must not be nil")
	}
	if rep == nil {
		rep = fatal.NewReporter(logg)
	}
	s := &Server{
		svc:   svc,
		cfg:   cfg,
		logg:  logg,
		fatal: rep,
	}
	s.gs = grpc.NewServer(
		grpc.StatsHandler(&connLogger{log: logg}),
		grpc.ChainUnaryInterceptor(s.recoverUnary),
		grpc.ChainStreamInterceptor(s.recoverStream),
	)
	transport.RegisterSSServer(s.gs, s)
	return s, nil
}

// panicToStatus converts the fatal error of recovered handler panic into gRPC status.
// Must be deferred before fatal.Recover so it runs after it.
func panicToStatus(errp *error) {
	if *errp != nil && errors.Is(*errp, &models.ErrFatal{}) {
		if _, ok := status.FromError(*errp); !ok {
			*errp = toStatus(*errp)
		}
	}
}

func (s *Server) recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer panicToStatus(&err)
	defer s.fatal.Recover("gRPC handler "+info.FullMethod, &err)
	return handler(ctx, req)
}

func (s *Server) recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer panicToStatus(&err)
	defer s.fatal.Recover("gRPC handler "+info.FullMethod, &err)
	return handler(srv, ss)
}

// ListenAndServe binds, registers the gRPC service, and blocks until ctx is
// cancelled (which triggers GracefulStop) or the listener is closed.
func (s *Server) ListenAndServe(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.Addr, err)
	}

	s.fatal.Go("gRPC server stop", func() {
		<-ctx.Done()
		s.gs.GracefulStop()
	})

	if s.logg != nil {
		s.logg.Info("gRPC server listening", "addr", s.cfg.Addr)
	}

	// Serve returns nil after GracefulStop; any other return is a real error.
	return s.gs.Serve(lis)
}
