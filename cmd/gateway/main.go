package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/zukarusan/streamchat-gateway/adapter/kick"
	"github.com/zukarusan/streamchat-gateway/adapter/twitch"
	"github.com/zukarusan/streamchat-gateway/adapter/youtube"
	"github.com/zukarusan/streamchat-gateway/chat"
	"github.com/zukarusan/streamchat-gateway/config"
	"github.com/zukarusan/streamchat-gateway/emote"
	chatv1 "github.com/zukarusan/streamchat-gateway/gen/chat/v1"
	"github.com/zukarusan/streamchat-gateway/media"
	"github.com/zukarusan/streamchat-gateway/storage/sqlite"
	"github.com/zukarusan/streamchat-gateway/transport/grpcapi"
	"github.com/zukarusan/streamchat-gateway/transport/httpapi"
	"github.com/zukarusan/streamchat-gateway/transport/wsapi"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("CONFIG_PATH"), "path to YAML config file")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*cfgPath, logger); err != nil {
		logger.Error("gateway failed", "err", err)
		os.Exit(1)
	}
}

func run(cfgPath string, logger *slog.Logger) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	policy, err := chat.NewIngressPolicy(cfg.Filter.BlockedUsers, cfg.Filter.BlockedWords, cfg.Filter.BlockedRegex)
	if err != nil {
		return fmt.Errorf("build ingress policy: %w", err)
	}

	var store chat.Store
	if cfg.Storage.Driver == "sqlite" {
		sqliteStore, err := sqlite.Open(sqlite.Options{
			Path:          cfg.Storage.SQLite.Path,
			WALMode:       cfg.Storage.SQLite.WALMode,
			RetentionDays: cfg.Storage.SQLite.RetentionDays,
			Logger:        logger,
		})
		if err != nil {
			return fmt.Errorf("open sqlite store: %w", err)
		}
		store = sqliteStore
		defer func() {
			if err := store.Close(); err != nil {
				logger.Error("close sqlite store", "err", err)
			}
		}()
	}

	hub := chat.NewHub(chat.Options{
		HistorySize:   cfg.Hub.HistorySize,
		IngressPolicy: policy,
		PublishFilter: cfg.PubSub.PublishFilter,
		Store:         store,
		Logger:        logger,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var enabled []chat.Platform
	register := func(a chat.Adapter) {
		p := a.Platform()
		hub.Register(a)
		enabled = append(enabled, p)
		hub.SetServiceStatus(initialServiceStatus(p, chat.StateConnecting))
	}
	defer func() {
		for _, p := range enabled {
			hub.SetServiceStatus(initialServiceStatus(p, chat.StateNotConnected))
		}
	}()

	emoteStore := emote.NewStore(emote.WithTTL(cfg.Emotes.TTL))

	signer, err := media.NewSigner([]byte(cfg.Media.Secret))
	if err != nil {
		return fmt.Errorf("init media signer: %w", err)
	}
	var mediaHandler atomic.Pointer[http.Handler]
	setMediaHandler := func(enabled bool, maxBytes int64) {
		var h http.Handler
		if enabled {
			h = media.Handler(signer, media.WithMaxBytes(maxBytes))
		} else {
			h = http.NotFoundHandler()
		}
		mediaHandler.Store(&h)
	}
	setMediaHandler(cfg.Media.Enabled, cfg.Media.MaxBytes)

	var cm *chat.ConnectionManager
	rtCfg := config.NewRuntimeConfigManager(cfg, config.RuntimeConfigHooks{
		OnFilter: hub.SetIngressPolicy,
		OnPublishFilter: func(pf chat.Filter) {
			hub.SetPublishFilter(pf)
		},
		OnEmotes: func(ec config.EmotesConfig) {
			if ec.TTL > 0 {
				emoteStore.SetTTL(ec.TTL)
			}
			if ec.Enabled {
				go refreshEmotes(ctx, emoteStore, logger)
			}
		},
		OnMedia: func(mc config.RuntimeMediaConfig) {
			setMediaHandler(mc.Enabled, mc.MaxBytes)
		},
		OnPlatforms: func(pc config.RuntimePlatformsConfig) {
			if cm != nil {
				cm.SetYouTubeLiveChatIDs(pc.YouTube.UseOfficialAPI)
			}
		},
	})
	rtCfg.SetConfigPath(cfgPath)

	factory := func(connCtx context.Context, platform chat.Platform, target string) (chat.Adapter, error) {
		switch platform {
		case chat.PlatformTwitch:
			tw := rtCfg.TwitchRuntime()
			return twitch.New(twitch.Config{
				Channels:   []string{target},
				Username:   tw.Username,
				OAuthToken: cfg.Platforms.Twitch.OAuthToken,
			}), nil
		case chat.PlatformYouTube:
			yt := rtCfg.YouTubeRuntime()
			ytCfg := youtube.Config{
				UseOfficialAPI: yt.UseOfficialAPI,
				APIKey:         cfg.Platforms.YouTube.APIKey,
				OAuthToken:     cfg.Platforms.YouTube.OAuthToken,
				PollInterval:   yt.PollInterval,
				Logger:         logger,
			}
			if yt.UseOfficialAPI {
				ytCfg.LiveChatIDs = []string{target}
			} else {
				ytCfg.VideoIDs = []string{target}
			}
			return youtube.New(connCtx, ytCfg)
		case chat.PlatformKick:
			kc := rtCfg.KickRuntime()
			return kick.New(kick.Config{
				ChatroomIDs:     []string{target},
				PusherURL:       kc.PusherURL,
				UserAccessToken: cfg.Platforms.Kick.UserAccessToken,
				Logger:          logger,
			})
		default:
			return nil, fmt.Errorf("%w: %s", chat.ErrUnknownPlatform, platform)
		}
	}
	cm = chat.NewConnectionManager(
		ctx,
		hub,
		factory,
		chat.WithYouTubeLiveChatIDs(rtCfg.YouTubeRuntime().UseOfficialAPI),
		chat.WithKickResolver(func(resolveCtx context.Context, slug string) (string, error) {
			return kick.ResolveChatroomID(resolveCtx, "", slug)
		}),
	)

	if cfg.Platforms.Twitch.Enabled {
		register(twitch.New(twitch.Config{
			Channels:   cfg.Platforms.Twitch.Channels,
			Username:   cfg.Platforms.Twitch.Username,
			OAuthToken: cfg.Platforms.Twitch.OAuthToken,
		}))
		for _, ch := range cfg.Platforms.Twitch.Channels {
			cm.RegisterStatic(chat.PlatformTwitch, ch)
		}
	}
	if cfg.Platforms.YouTube.Enabled {
		ytAdp, err := youtube.New(ctx, youtube.Config{
			UseOfficialAPI: cfg.Platforms.YouTube.UseOfficialAPI,
			VideoIDs:       cfg.Platforms.YouTube.VideoIDs,
			APIKey:         cfg.Platforms.YouTube.APIKey,
			OAuthToken:     cfg.Platforms.YouTube.OAuthToken,
			LiveChatIDs:    cfg.Platforms.YouTube.LiveChatIDs,
			PollInterval:   cfg.Platforms.YouTube.PollInterval,
			Logger:         logger,
		})
		if err != nil {
			return fmt.Errorf("init youtube adapter: %w", err)
		}
		register(ytAdp)
		if cfg.Platforms.YouTube.UseOfficialAPI {
			for _, id := range cfg.Platforms.YouTube.LiveChatIDs {
				cm.RegisterStatic(chat.PlatformYouTube, id)
			}
		} else {
			for _, id := range cfg.Platforms.YouTube.VideoIDs {
				cm.RegisterStatic(chat.PlatformYouTube, id)
			}
		}
	}
	if cfg.Platforms.Kick.Enabled {
		kickAdp, err := kick.New(kick.Config{
			ChatroomIDs:     cfg.Platforms.Kick.ChatroomIDs,
			PusherURL:       cfg.Platforms.Kick.PusherURL,
			UserAccessToken: cfg.Platforms.Kick.UserAccessToken,
			Logger:          logger,
		})
		if err != nil {
			return fmt.Errorf("init kick adapter: %w", err)
		}
		register(kickAdp)
		for _, id := range cfg.Platforms.Kick.ChatroomIDs {
			cm.RegisterStatic(chat.PlatformKick, id)
		}
	}

	go hub.Start(ctx)

	if cfg.Emotes.Enabled {
		go refreshEmotes(ctx, emoteStore, logger)
	}

	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", wsapi.New(hub))
	mux.HandleFunc("GET /media", func(w http.ResponseWriter, r *http.Request) {
		(*mediaHandler.Load()).ServeHTTP(w, r)
	})
	httpHandler := httpapi.New(hub, cfg.Server.AdminToken)
	httpHandler.SetAllowInsecureAdmin(cfg.Server.AllowInsecureAdmin)
	httpHandler.SetConnectionManager(cm)
	httpHandler.SetRuntimeConfig(rtCfg)
	mux.Handle("/", httpHandler.Handler())

	httpSrv := &http.Server{
		Addr:              cfg.Server.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("http+sse listening", "addr", cfg.Server.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "err", err)
			stop()
		}
	}()

	lis, err := net.Listen("tcp", cfg.Server.GRPCAddr)
	if err != nil {
		return fmt.Errorf("grpc listen %s: %w", cfg.Server.GRPCAddr, err)
	}
	grpcSrv := grpc.NewServer()
	grpcHandler := grpcapi.New(hub, cfg.Server.AdminToken)
	grpcHandler.SetAllowInsecureAdmin(cfg.Server.AllowInsecureAdmin)
	grpcHandler.SetConnectionManager(cm)
	chatv1.RegisterChatGatewayServiceServer(grpcSrv, grpcHandler)
	reflection.Register(grpcSrv)
	go func() {
		logger.Info("grpc listening", "addr", cfg.Server.GRPCAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			logger.Error("grpc server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	grpcSrv.GracefulStop()
	cm.Wait()
	return nil
}

func refreshEmotes(ctx context.Context, store *emote.Store, logger *slog.Logger) {
	if err := store.RefreshGlobal(ctx); err != nil {
		logger.Warn("emote catalog refresh partial failure", "err", err)
	}
}

func initialServiceStatus(p chat.Platform, state chat.ConnectionState) chat.ServiceStatus {
	return chat.ServiceStatus{
		TypeID:          string(p),
		InstanceID:      "default",
		Name:            string(p),
		Enabled:         true,
		ConnectionState: state,
		Viewers:         -1,
		Followers:       -1,
	}
}
