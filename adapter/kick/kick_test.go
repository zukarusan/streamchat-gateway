package kick

import (
	"testing"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestParseKickEvent(t *testing.T) {
	env := pusherEnvelope{
		Event:   `App\Events\ChatMessageEvent`,
		Channel: "chatrooms.42.v2",
		Data:    `{"id":"m1","chatroom_id":42,"content":"gg","created_at":"2026-01-01T00:00:00Z","sender":{"id":7,"username":"kicker","identity":{"color":"#00ff00","badges":[{"type":"moderator"}]}}}`,
	}
	msg, ok := parseKickEvent(env)
	if !ok {
		t.Fatal("expected event to parse")
	}
	if msg.ID != "m1" || msg.Platform != chat.PlatformKick || msg.Channel != "42" || msg.Username != "kicker" || msg.Text != "gg" {
		t.Fatalf("unexpected msg: %+v", msg)
	}
	if len(msg.Badges) != 1 || msg.Badges[0] != "moderator" || msg.Meta["color"] != "#00ff00" {
		t.Fatalf("unexpected badges/meta: %+v %+v", msg.Badges, msg.Meta)
	}
}
