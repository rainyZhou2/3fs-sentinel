package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"sync"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const FormatVersion = parser.FormatVersion

const (
	DefaultRPCRate     = 6
	DefaultRPCBurst    = 4
	DefaultConcurrency = 2
)

type Runner interface {
	Run(context.Context, string, string, string, io.Writer) (command.Result, error)
}
type Config struct {
	ClusterID, Release        string
	Certificates              *CertificateSource
	AllowedClients            map[string]bool
	PerClientRate, GlobalRate rate.Limit
	RPCBurst                  int
	MaxConcurrent             int
}
type Server struct {
	gatewayv1.UnimplementedAdminGatewayServer
	config    Config
	runner    Runner
	logger    *slog.Logger
	semaphore chan struct{}
	admission chan struct{}
	global    *rate.Limiter
	mu        sync.Mutex
	limiters  map[string]*rate.Limiter
}

func New(config Config, runner Runner, logger *slog.Logger) *Server {
	if config.MaxConcurrent <= 0 {
		config.MaxConcurrent = DefaultConcurrency
	}
	if config.PerClientRate <= 0 {
		config.PerClientRate = DefaultRPCRate
	}
	if config.GlobalRate <= 0 {
		config.GlobalRate = DefaultRPCRate
	}
	if config.RPCBurst <= 0 {
		config.RPCBurst = DefaultRPCBurst
	}
	return &Server{
		config: config, runner: runner, logger: logger,
		semaphore: make(chan struct{}, config.MaxConcurrent),
		admission: make(chan struct{}, config.MaxConcurrent+config.RPCBurst),
		global:    rate.NewLimiter(config.GlobalRate, config.RPCBurst),
		limiters:  map[string]*rate.Limiter{},
	}
}

func (s *Server) Capabilities(ctx context.Context, request *gatewayv1.CapabilitiesRequest) (*gatewayv1.CapabilitiesResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := s.authorize(ctx, "Capabilities", request.ClusterId); err != nil {
		return nil, err
	}
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return &gatewayv1.CapabilitiesResponse{Release: s.config.Release, SupportedRpcs: []string{"Capabilities", "ListNodes", "ListTargets", "ListChains", "ListChainTables"}, ChunkLevelVerified: false, ChainVersionCapture: true}, nil
}
func (s *Server) ListNodes(q *gatewayv1.QueryRequest, stream gatewayv1.AdminGateway_ListNodesServer) error {
	return s.query(stream.Context(), stream, q, "list-nodes")
}
func (s *Server) ListTargets(q *gatewayv1.QueryRequest, stream gatewayv1.AdminGateway_ListTargetsServer) error {
	return s.query(stream.Context(), stream, q, "list-targets")
}
func (s *Server) ListChains(q *gatewayv1.QueryRequest, stream gatewayv1.AdminGateway_ListChainsServer) error {
	return s.query(stream.Context(), stream, q, "list-chains")
}
func (s *Server) ListChainTables(q *gatewayv1.QueryRequest, stream gatewayv1.AdminGateway_ListChainTablesServer) error {
	return s.query(stream.Context(), stream, q, "list-chain-tables")
}

type chunkStream interface {
	Send(*gatewayv1.CommandChunk) error
}

func (s *Server) query(ctx context.Context, stream chunkStream, request *gatewayv1.QueryRequest, name string) error {
	if request == nil {
		return status.Error(codes.InvalidArgument, "request is required")
	}
	if err := s.authorize(ctx, name, request.ClusterId); err != nil {
		return err
	}
	if request.FormatVersion != "" && request.FormatVersion != FormatVersion {
		return status.Error(codes.FailedPrecondition, "unsupported output format version")
	}
	if name != "list-chains" && request.Table != nil {
		return status.Error(codes.InvalidArgument, "table selector is only valid for ListChains")
	}
	if err := s.admit(ctx, true); err != nil {
		return err
	}
	defer func() { <-s.semaphore }()
	writer := &streamWriter{stream: stream, format: FormatVersion, identity: identity(ctx)}
	tableID, version := "", ""
	if request.Table != nil {
		tableID, version = request.Table.TableId, request.Table.Version
	}
	result, err := s.runner.Run(ctx, name, tableID, version, writer)
	writer.commandID = result.CommandID
	s.logger.Info("admin query completed", "commandID", result.CommandID, "command", name, "identity", writer.identity, "startedAt", result.StartedAt, "finishedAt", result.FinishedAt, "outputHash", result.OutputSHA256, "outputBytes", result.OutputBytes, "success", err == nil)
	if err != nil {
		return status.Error(codes.Unavailable, "fixed admin query failed")
	}
	return stream.Send(&gatewayv1.CommandChunk{Sequence: writer.sequence, Last: true, CommandId: result.CommandID, ObservedAt: result.StartedAt.Format(time.RFC3339Nano), FormatVersion: FormatVersion})
}

func (s *Server) authorize(ctx context.Context, rpc, cluster string) error {
	if cluster != s.config.ClusterID {
		return status.Error(codes.InvalidArgument, "unknown cluster selector")
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p.AuthInfo == nil {
		return status.Error(codes.Unauthenticated, "mTLS identity is required")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return status.Error(codes.Unauthenticated, "verified client certificate is required")
	}
	chain := tlsInfo.State.VerifiedChains[0]
	if s.config.Certificates != nil && !s.config.Certificates.trusted(chain) {
		return status.Error(codes.Unauthenticated, "client certificate is no longer valid")
	}
	identity := chain[0].Subject.CommonName
	if !s.config.AllowedClients[identity] {
		return status.Error(codes.PermissionDenied, "client identity is not authorized")
	}
	return nil
}

func (s *Server) wait(ctx context.Context) error {
	return s.admit(ctx, false)
}

func (s *Server) admit(ctx context.Context, command bool) (err error) {
	select {
	case s.admission <- struct{}{}:
		defer func() { <-s.admission }()
	default:
		return status.Error(codes.ResourceExhausted, "gateway rate queue full")
	}
	if command {
		select {
		case s.semaphore <- struct{}{}:
			defer func() {
				if err != nil {
					<-s.semaphore
				}
			}()
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
	clientIdentity := identity(ctx)
	s.mu.Lock()
	limiter := s.limiters[clientIdentity]
	if limiter == nil {
		// A complete topology capture issues several RPCs back-to-back.
		limiter = rate.NewLimiter(s.config.PerClientRate, s.config.RPCBurst)
		s.limiters[clientIdentity] = limiter
	}
	s.mu.Unlock()
	for _, budget := range []*rate.Limiter{limiter, s.global} {
		if err := budget.Wait(ctx); err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return status.Error(codes.ResourceExhausted, "gateway RPC budget exhausted before deadline")
		}
	}
	return nil
}

type streamWriter struct {
	stream                      chunkStream
	sequence                    uint64
	commandID, identity, format string
	observedAt                  time.Time
}

func (w *streamWriter) SetCommandMetadata(id string, observedAt time.Time) {
	w.commandID, w.observedAt = id, observedAt
}
func (w *streamWriter) Write(p []byte) (int, error) {
	original := len(p)
	for len(p) > 0 {
		size := len(p)
		if size > 64*1024 {
			size = 64 * 1024
		}
		chunk := &gatewayv1.CommandChunk{Data: append([]byte(nil), p[:size]...), Sequence: w.sequence, CommandId: w.commandID, ObservedAt: w.observedAt.UTC().Format(time.RFC3339Nano), FormatVersion: w.format}
		if err := w.stream.Send(chunk); err != nil {
			return 0, err
		}
		w.sequence++
		p = p[size:]
	}
	return original, nil
}

func identity(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.AuthInfo == nil {
		return ""
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return ""
	}
	return tlsInfo.State.VerifiedChains[0][0].Subject.CommonName
}
func SanitizeIdentifier(value string) string {
	hash := sha256.Sum256([]byte(value))
	return hex.EncodeToString(hash[:8])
}
