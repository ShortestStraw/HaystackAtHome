package server

import (
	"context"
	"testing"

	"HaystackAtHome/internal/ss/fatal"
	"HaystackAtHome/internal/ss/models"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type noopService struct{ models.Service }

func newRecoverTestServer(t *testing.T) (*Server, *fatal.Reporter) {
	t.Helper()
	rep := fatal.NewReporter(nil)
	s, err := New(Config{Addr: "127.0.0.1:0"}, noopService{}, nil, rep)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, rep
}

func TestUnaryHandlerPanicIsFatal(t *testing.T) {
	s, rep := newRecoverTestServer(t)
	_, err := s.recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/haystack.SS/DelObj"},
		func(ctx context.Context, req any) (any, error) { panic("boom") })
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("status: got %v, want Unavailable", err)
	}
	if rep.Err() == nil {
		t.Fatalf("panic is not reported as fatal")
	}
}

func TestStreamHandlerPanicIsFatal(t *testing.T) {
	s, rep := newRecoverTestServer(t)
	err := s.recoverStream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/haystack.SS/PutObj"},
		func(srv any, ss grpc.ServerStream) error { panic("boom") })
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("status: got %v, want Unavailable", err)
	}
	if rep.Err() == nil {
		t.Fatalf("panic is not reported as fatal")
	}
}

func TestHandlerErrorIsNotFatal(t *testing.T) {
	s, rep := newRecoverTestServer(t)
	want := status.Error(codes.NotFound, "no such object")
	_, err := s.recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/haystack.SS/GetObj"},
		func(ctx context.Context, req any) (any, error) { return nil, want })
	if err != want {
		t.Fatalf("error: got %v, want %v", err, want)
	}
	if rep.Err() != nil {
		t.Fatalf("plain handler error reported as fatal: %v", rep.Err())
	}
}
