package grpcapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/zukarusan/streamchat-gateway/chat"
	chatv1 "github.com/zukarusan/streamchat-gateway/gen/chat/v1"
)

const (
	defaultChatsLimit = 100
	maxChatsLimit     = 1000
)

type Server struct {
	chatv1.UnimplementedChatGatewayServiceServer
	hub                *chat.Hub
	conns              *chat.ConnectionManager
	adminToken         string
	allowInsecureAdmin bool
}

func New(hub *chat.Hub, adminToken string) *Server {
	return &Server{hub: hub, adminToken: adminToken}
}

func (s *Server) SetConnectionManager(cm *chat.ConnectionManager) {
	s.conns = cm
}

func (s *Server) SetAllowInsecureAdmin(allow bool) {
	s.allowInsecureAdmin = allow
}

func (s *Server) GetChats(_ context.Context, req *chatv1.GetChatsRequest) (*chatv1.GetChatsResponse, error) {
	if req.GetLimit() < 0 || req.GetWindowSeconds() < 0 {
		return nil, status.Error(codes.InvalidArgument, "limit and window_seconds must be non-negative")
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = defaultChatsLimit
	} else if limit > maxChatsLimit {
		limit = maxChatsLimit
	}
	var from, to time.Time
	if req.GetFrom() != nil {
		from = req.GetFrom().AsTime().UTC()
	}
	if req.GetTo() != nil {
		to = req.GetTo().AsTime().UTC()
	}
	if req.GetWindowSeconds() > 0 && (!from.IsZero() || !to.IsZero()) {
		return nil, status.Error(codes.InvalidArgument, "cannot combine window_seconds with from/to")
	}
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		return nil, status.Error(codes.InvalidArgument, "from must not be after to")
	}

	var msgs []chat.Message
	if !from.IsZero() || !to.IsZero() {
		msgs = s.hub.QueryRange(limit, from, to, fromProtoFilter(req.GetFilter()))
	} else {
		window := time.Duration(req.GetWindowSeconds()) * time.Second
		msgs = s.hub.Query(limit, window, fromProtoFilter(req.GetFilter()))
	}
	out := make([]*chatv1.ChatMessage, len(msgs))
	for i, m := range msgs {
		out[i] = toProtoMessage(m)
	}
	return &chatv1.GetChatsResponse{Messages: out}, nil
}

func (s *Server) StreamChats(req *chatv1.StreamChatsRequest, stream chatv1.ChatGatewayService_StreamChatsServer) error {
	ch := s.hub.Subscribe(stream.Context(), fromProtoFilter(req.GetFilter()), 64)
	for {
		select {
		case m, open := <-ch:
			if !open {
				return nil
			}
			if err := stream.Send(&chatv1.StreamChatsResponse{Message: toProtoMessage(m)}); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *Server) SendChat(ctx context.Context, req *chatv1.SendChatRequest) (*chatv1.SendChatResponse, error) {
	if !s.authorized(ctx) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	err := s.hub.Send(ctx, chat.Platform(req.GetPlatform()), req.GetChannel(), req.GetText())
	if err != nil {
		switch {
		case errors.Is(err, chat.ErrInvalidInput):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, chat.ErrUnknownPlatform):
			return nil, status.Error(codes.NotFound, err.Error())
		default:
			return nil, status.Error(codes.Unavailable, err.Error())
		}
	}
	return &chatv1.SendChatResponse{Ok: true}, nil
}

func (s *Server) StartRecording(ctx context.Context, req *chatv1.StartRecordingRequest) (*chatv1.StartRecordingResponse, error) {
	if !s.authorized(ctx) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	if req.GetDurationSeconds() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "duration_seconds must be positive")
	}
	var startAt time.Time
	if req.GetStartAt() != nil {
		startAt = req.GetStartAt().AsTime().UTC()
	}
	// Recording outlives the triggering RPC.
	rec, err := s.hub.StartRecording(context.Background(), startAt, time.Duration(req.GetDurationSeconds())*time.Second, fromProtoFilter(req.GetFilter()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &chatv1.StartRecordingResponse{Recording: toProtoRecording(rec)}, nil
}

func (s *Server) GetRecording(_ context.Context, req *chatv1.GetRecordingRequest) (*chatv1.GetRecordingResponse, error) {
	rec, ok := s.hub.GetRecording(req.GetId())
	if !ok {
		return nil, status.Error(codes.NotFound, "recording not found")
	}
	return &chatv1.GetRecordingResponse{Recording: toProtoRecording(rec)}, nil
}

func (s *Server) GetState(_ context.Context, _ *chatv1.GetStateRequest) (*chatv1.GetStateResponse, error) {
	snap := s.hub.State()
	svcs := make([]*chatv1.ServiceStatus, len(snap.Services))
	for i, svc := range snap.Services {
		svcs[i] = &chatv1.ServiceStatus{
			TypeId:                svc.TypeID,
			InstanceId:            svc.InstanceID,
			Name:                  svc.Name,
			Enabled:               svc.Enabled,
			ConnectionState:       string(svc.ConnectionState),
			Viewers:               int64(svc.Viewers),
			ViewersCounterEnabled: svc.ViewersCounterEnabled,
			Followers:             int64(svc.Followers),
			Detail:                svc.Detail,
		}
	}
	return &chatv1.GetStateResponse{
		Services: svcs,
		Viewers:  int64(snap.Viewers),
	}, nil
}

func (s *Server) ListConnections(_ context.Context, _ *chatv1.ListConnectionsRequest) (*chatv1.ListConnectionsResponse, error) {
	if s.conns == nil {
		return &chatv1.ListConnectionsResponse{}, nil
	}
	list := s.conns.List()
	out := make([]*chatv1.ConnectionInfo, len(list))
	for i, c := range list {
		out[i] = toProtoConnection(c)
	}
	return &chatv1.ListConnectionsResponse{Connections: out}, nil
}

func (s *Server) AddConnection(ctx context.Context, req *chatv1.AddConnectionRequest) (*chatv1.AddConnectionResponse, error) {
	if !s.authorized(ctx) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	if s.conns == nil {
		return nil, status.Error(codes.Unimplemented, "connections api not configured")
	}
	info, err := s.conns.Add(chat.Platform(req.GetPlatform()), req.GetTarget())
	if err != nil {
		switch {
		case errors.Is(err, chat.ErrInvalidInput):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, chat.ErrUnknownPlatform):
			return nil, status.Error(codes.NotFound, err.Error())
		case errors.Is(err, chat.ErrConnectionExists):
			return nil, status.Error(codes.AlreadyExists, err.Error())
		case errors.Is(err, chat.ErrTooManyConnections):
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		default:
			return nil, status.Error(codes.Unavailable, err.Error())
		}
	}
	return &chatv1.AddConnectionResponse{Connection: toProtoConnection(info)}, nil
}

func (s *Server) RemoveConnection(ctx context.Context, req *chatv1.RemoveConnectionRequest) (*chatv1.RemoveConnectionResponse, error) {
	if !s.authorized(ctx) {
		return nil, status.Error(codes.Unauthenticated, "unauthorized")
	}
	if s.conns == nil {
		return nil, status.Error(codes.Unimplemented, "connections api not configured")
	}
	id := req.GetId()
	if err := s.conns.Remove(ctx, id); err != nil {
		switch {
		case errors.Is(err, chat.ErrConnectionNotFound):
			return nil, status.Error(codes.NotFound, err.Error())
		case errors.Is(err, chat.ErrStaticConnection):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case errors.Is(err, context.Canceled):
			return nil, status.Error(codes.Canceled, err.Error())
		case errors.Is(err, context.DeadlineExceeded):
			return nil, status.Error(codes.DeadlineExceeded, err.Error())
		default:
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &chatv1.RemoveConnectionResponse{Ok: true, Id: id}, nil
}

func (s *Server) authorized(ctx context.Context) bool {
	if s.adminToken != "" {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return false
		}
		vals := md.Get("authorization")
		if len(vals) == 0 {
			return false
		}
		got, ok := strings.CutPrefix(vals[0], "Bearer ")
		if !ok || got == "" {
			return false
		}
		gotSum := sha256.Sum256([]byte(got))
		wantSum := sha256.Sum256([]byte(s.adminToken))
		return subtle.ConstantTimeCompare(gotSum[:], wantSum[:]) == 1
	}
	if s.allowInsecureAdmin {
		return true
	}
	return isLoopbackPeer(ctx)
}

func isLoopbackPeer(ctx context.Context) bool {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return false
	}
	if tcpAddr, ok := p.Addr.(*net.TCPAddr); ok {
		if ip, ok := netip.AddrFromSlice(tcpAddr.IP); ok {
			return ip.Unmap().IsLoopback()
		}
		return false
	}
	host := strings.TrimSpace(p.Addr.String())
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func fromProtoFilter(pf *chatv1.ChatFilter) chat.Filter {
	if pf == nil {
		return chat.Filter{}
	}
	var f chat.Filter
	for _, p := range pf.GetPlatforms() {
		f.Platforms = append(f.Platforms, chat.Platform(p))
	}
	f.Channels = append(slices.Clone(pf.GetChannels()), pf.GetVideoIds()...)
	for _, e := range pf.GetEvents() {
		f.Events = append(f.Events, chat.EventType(e))
	}
	f.Users = pf.GetUsers()
	f.Contains = pf.GetContains()
	return f
}

func toProtoMessage(m chat.Message) *chatv1.ChatMessage {
	return &chatv1.ChatMessage{
		Id:        m.ID,
		Platform:  string(m.Platform),
		Channel:   m.Channel,
		UserId:    m.UserID,
		Username:  m.Username,
		Text:      m.Text,
		Event:     string(m.Event),
		Timestamp: timestamppb.New(m.Timestamp),
		Badges:    m.Badges,
		Meta:      m.Meta,
	}
}

func toProtoRecording(r chat.Recording) *chatv1.Recording {
	msgs := make([]*chatv1.ChatMessage, len(r.Messages))
	for i, m := range r.Messages {
		msgs[i] = toProtoMessage(m)
	}
	return &chatv1.Recording{
		Id:       r.ID,
		StartAt:  timestamppb.New(r.StartAt),
		EndAt:    timestamppb.New(r.EndAt),
		Done:     r.Done,
		Messages: msgs,
	}
}

func toProtoConnection(c chat.ConnectionInfo) *chatv1.ConnectionInfo {
	return &chatv1.ConnectionInfo{
		Id:        c.ID,
		Platform:  string(c.Platform),
		Target:    c.Target,
		Source:    c.Source,
		State:     c.State,
		StartedAt: timestamppb.New(c.StartedAt),
		Error:     c.Error,
	}
}
