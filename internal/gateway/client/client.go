package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"os"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type Client struct {
	connection *grpc.ClientConn
	rpc        gatewayv1.AdminGatewayClient
}

func Dial(ctx context.Context, endpoint, caFile, certFile, keyFile, serverName string) (*Client, error) {
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("gateway CA is invalid")
	}
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	credentials := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{certificate}, ServerName: serverName})
	connection, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(credentials))
	if err != nil {
		return nil, err
	}
	return &Client{connection: connection, rpc: gatewayv1.NewAdminGatewayClient(connection)}, nil
}
func (c *Client) Close() error { return c.connection.Close() }
func (c *Client) Capabilities(ctx context.Context, cluster string) (*gatewayv1.CapabilitiesResponse, error) {
	return c.rpc.Capabilities(ctx, &gatewayv1.CapabilitiesRequest{ClusterId: cluster})
}

type stream interface {
	Recv() (*gatewayv1.CommandChunk, error)
}

func (c *Client) Stream(ctx context.Context, method string, request *gatewayv1.QueryRequest) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	var stream stream
	var err error
	switch method {
	case "list-nodes":
		stream, err = c.rpc.ListNodes(ctx, request)
	case "list-targets":
		stream, err = c.rpc.ListTargets(ctx, request)
	case "list-chains":
		stream, err = c.rpc.ListChains(ctx, request)
	case "list-chain-tables":
		stream, err = c.rpc.ListChainTables(ctx, request)
	default:
		cancel()
		return nil, fmt.Errorf("unsupported stream %q", method)
	}
	if err != nil {
		cancel()
		return nil, err
	}
	reader, writer := io.Pipe()
	go func() {
		defer cancel()
		var expected uint64
		commandID := ""
		for {
			chunk, recvErr := stream.Recv()
			if recvErr == io.EOF {
				writer.CloseWithError(io.ErrUnexpectedEOF)
				return
			}
			if recvErr != nil {
				writer.CloseWithError(recvErr)
				return
			}
			if chunk.CommandId == "" || chunk.FormatVersion != request.FormatVersion || chunk.Sequence != expected {
				writer.CloseWithError(fmt.Errorf("command chunk sequence mismatch"))
				return
			}
			if commandID == "" {
				commandID = chunk.CommandId
			} else if commandID != chunk.CommandId {
				writer.CloseWithError(fmt.Errorf("command ID changed during stream"))
				return
			}
			if _, err := time.Parse(time.RFC3339Nano, chunk.ObservedAt); err != nil {
				writer.CloseWithError(fmt.Errorf("invalid observedAt"))
				return
			}
			if len(chunk.Data) > 0 {
				if _, err := writer.Write(chunk.Data); err != nil {
					return
				}
			}
			expected++
			if chunk.Last {
				if _, err := stream.Recv(); err != io.EOF {
					if err == nil {
						err = fmt.Errorf("unexpected data after final chunk")
					}
					writer.CloseWithError(err)
					return
				}
				writer.Close()
				return
			}
		}
	}()
	return &readCloser{Reader: reader, close: func() error { cancel(); return reader.Close() }}, nil
}

type readCloser struct {
	io.Reader
	close func() error
}

func (r *readCloser) Close() error { return r.close() }
