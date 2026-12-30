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

	// GetChats
	res, err := client.GetChats(ctx, &chatv1.GetChatsRequest{Limit: 5, WindowSeconds: 60})
	if err != nil || len(res.GetMessages()) != 1 || res.GetMessages()[0].GetId() != "1" {
		t.Fatalf("GetChats = %v, %v", res, err)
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
}
