package control

import (
	"context"
	"errors"

	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-node/pkg/services/sidechain"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) checkMetadataChainsRequest(req SignedMessage) error {
	err := s.isValidRequest(req)
	if err != nil {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	err = s.ready()
	if err != nil {
		return err
	}
	if s.metaChains == nil {
		return status.Error(codes.FailedPrecondition, "metadata service is disabled")
	}
	return nil
}

// ListMetadataChains returns state of metadata chains the node takes part in.
func (s *Server) ListMetadataChains(_ context.Context, req *control.ListMetadataChainsRequest) (*control.ListMetadataChainsResponse, error) {
	err := s.checkMetadataChainsRequest(req)
	if err != nil {
		return nil, err
	}

	chains := s.metaChains.List()
	body := &control.ListMetadataChainsResponse_Body{
		Chains: make([]*control.ListMetadataChainsResponse_Body_Chain, 0, len(chains)),
	}
	for _, c := range chains {
		body.Chains = append(body.Chains, &control.ListMetadataChainsResponse_Body_Chain{
			ContainerId: c.Container[:],
			Magic:       c.Magic,
			Height:      c.Height,
			Peers:       uint32(c.Peers),
			Synced:      c.Synced,
		})
	}

	resp := &control.ListMetadataChainsResponse{Body: body}
	err = SignMessage(s.key, resp)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}

// MetadataChainRPC performs Neo JSON-RPC call in the metadata chain.
func (s *Server) MetadataChainRPC(ctx context.Context, req *control.MetadataChainRPCRequest) (*control.MetadataChainRPCResponse, error) {
	err := s.checkMetadataChainsRequest(req)
	if err != nil {
		return nil, err
	}

	cnr, err := cid.DecodeBytes(req.GetBody().GetContainerId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid container ID: %s", err)
	}

	res, err := s.metaChains.CallRPC(ctx, cnr, req.GetBody().GetMethod(), req.GetBody().GetParams())
	if err != nil {
		if errors.Is(err, sidechain.ErrChainNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	resp := &control.MetadataChainRPCResponse{Body: &control.MetadataChainRPCResponse_Body{Response: res}}
	err = SignMessage(s.key, resp)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}
