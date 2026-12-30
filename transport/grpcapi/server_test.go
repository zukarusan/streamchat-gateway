package grpcapi

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/zukarusan/streamchat-gateway/chat"
	chatv1 "github.com/zukarusan/streamchat-gateway/gen/chat/v1"
)

type fakeSender struct {
	platform chat.Platform
	last     string
}

func (f *fakeSender) Platform() chat.Platform                        { return f.platform }
func (f *fakeSender) Run(ctx context.Context, _ chan<- chat.Message) error { <-ctx.Done(); return ctx.Err() }
func (f *fakeSender) Send(_ context.Context, ch, text string) error  { f.last = ch + ":" + text; return nil }

func TestGRPCQueryStreamAndAdminSend(t *testing.T) {
	hub := chat.NewHub(chat.Options{HistorySize: 10})
	tw := &fakeSender{platform: chat.PlatformTwitch}
	hub.Register(tw)
	hub.Publish(chat.Message{ID: "1", Platform: chat.PlatformTwitch, Channel: "ch1", Username: "alice", Text: "hi", Event: chat.EventChat, Timestamp: time.Now().UTC()})
	slot := time.Date(2026, 12, 30, 0, 0, 30, 0, time.UTC)
	hub.Publish(chat.Message{ID: "range1", Platform: chat.PlatformKick, Channel: "ch2", Username: "bob", Text: "midnight", Event: chat.EventChat, Timestamp: slot})

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	chatv1.RegisterChatGatewayServiceServer(srv, New(hub, "secret"))
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := chatv1.NewChatGatewayServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// GetChats (trailing window)
	res, err := client.GetChats(ctx, &chatv1.GetChatsRequest{Limit: 5, WindowSeconds: 60})
	if err != nil || len(res.GetMessages()) != 1 || res.GetMessages()[0].GetId() != "1" {
		t.Fatalf("GetChats = %v, %v", res, err)
	}

	// GetChats (explicit [from, to] range)
	fromTS := timestamppb.New(time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC))
	toTS := timestamppb.New(time.Date(2026, 12, 30, 0, 1, 0, 0, time.UTC))
	rRes, err := client.GetChats(ctx, &chatv1.GetChatsRequest{From: fromTS, To: toTS})
	if err != nil || len(rRes.GetMessages()) != 1 || rRes.GetMessages()[0].GetId() != "range1" {
		t.Fatalf("GetChats range = %v, %v", rRes, err)
	}
	if _, err := client.GetChats(ctx, &chatv1.GetChatsRequest{From: toTS, To: fromTS}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on inverted range, got %v", err)
	}

	// SendChat auth check + success
	if _, err := client.SendChat(ctx, &chatv1.SendChatRequest{Platform: "twitch", Channel: "ch1", Text: "yo"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}
	authCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer secret")
	if _, err := client.SendChat(authCtx, &chatv1.SendChatRequest{Platform: "twitch", Channel: "ch1", Text: "yo"}); err != nil {
		t.Fatalf("SendChat: %v", err)
	}
	if tw.last != "ch1:yo" {
		t.Fatalf("adapter sent = %q", tw.last)
	}

	// StreamChats
	stream, err := client.StreamChats(ctx, &chatv1.StreamChatsRequest{
		Filter: &chatv1.ChatFilter{Events: []string{"sub"}},
	})
	if err != nil {
		t.Fatalf("StreamChats: %v", err)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		hub.Publish(chat.Message{ID: "skip", Platform: chat.PlatformKick, Username: "a", Text: "chat", Event: chat.EventChat})
		hub.Publish(chat.Message{ID: "hit", Platform: chat.PlatformKick, Username: "b", Text: "sub", Event: chat.EventSub})
	}()
	got, err := stream.Recv()
	if err != nil || got.GetMessage().GetId() != "hit" {
		t.Fatalf("stream.Recv = %v, %v", got, err)
	}

	// StartRecording (past window completes immediately) + GetRecording
	recRes, err := client.StartRecording(ctx, &chatv1.StartRecordingRequest{
		StartAt:         fromTS,
		DurationSeconds: 60,
	})
	if err != nil || !recRes.GetRecording().GetDone() || len(recRes.GetRecording().GetMessages()) != 1 {
		t.Fatalf("StartRecording = %v, %v", recRes, err)
	}
	gotRec, err := client.GetRecording(ctx, &chatv1.GetRecordingRequest{Id: recRes.GetRecording().GetId()})
	if err != nil || len(gotRec.GetRecording().GetMessages()) != 1 || gotRec.GetRecording().GetMessages()[0].GetId() != "range1" {
		t.Fatalf("GetRecording = %v, %v", gotRec, err)
	}

	// GetState
	hub.SetServiceStatus(chat.ServiceStatus{
		TypeID:                "twitch",
		InstanceID:            "default",
		Name:                  "twitch",
		Enabled:               true,
		ConnectionState:       chat.StateConnected,
		Viewers:               15,
		ViewersCounterEnabled: true,
		Followers:             -1,
	})
	st, err := client.GetState(ctx, &chatv1.GetStateRequest{})
	if err != nil || st.GetViewers() != 15 || len(st.GetServices()) != 1 {
		t.Fatalf("GetState = %v, %v", st, err)
	}
	if got := st.GetServices()[0]; got.GetTypeId() != "twitch" || got.GetConnectionState() != string(chat.StateConnected) || got.GetFollowers() != -1 {
		t.Fatalf("unexpected ServiceStatus: %+v", got)
	}
}
