package proxy

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	pkgmqtt "github.com/absmach/propeller/pkg/mqtt"
	"github.com/absmach/propeller/pkg/proplet"
)

const (
	chunkBuffer       = 10
	containerChanSize = 100

	connTimeout    = 10
	reconnTimeout  = 1
	disconnTimeout = 250
	PubTopic       = "m/%s/c/%s/registry/server"
	SubTopic       = "m/%s/c/%s/registry/proplet"

	maxConcurrentFetches = 50
)

type ProxyService struct {
	orasconfig    HTTPProxyConfig
	pubsub        pkgmqtt.PubSub
	domainID      string
	channelID     string
	logger        *slog.Logger
	containerChan chan string
	dataChan      chan proplet.ChunkPayload
	fetching      map[string]bool
	fetchingMu    sync.Mutex
	activeFetches int
	activeFetchMu sync.Mutex
}

func NewService(ctx context.Context, pubsub pkgmqtt.PubSub, domainID, channelID string, httpCfg HTTPProxyConfig, logger *slog.Logger) (*ProxyService, error) {
	return &ProxyService{
		orasconfig:    httpCfg,
		pubsub:        pubsub,
		domainID:      domainID,
		channelID:     channelID,
		logger:        logger,
		containerChan: make(chan string, containerChanSize),
		dataChan:      make(chan proplet.ChunkPayload, chunkBuffer),
		fetching:      make(map[string]bool),
	}, nil
}

func (s *ProxyService) ContainerChan() chan string {
	return s.containerChan
}

func (s *ProxyService) StreamHTTP(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case containerName := <-s.containerChan:
			s.activeFetchMu.Lock()
			if s.activeFetches >= maxConcurrentFetches {
				s.activeFetchMu.Unlock()
				s.logger.Debug("已达到最大并发获取，正在排队请求",
					slog.String("container", containerName),
					slog.Int("max_concurrent", maxConcurrentFetches))

				continue
			}
			s.activeFetches++
			s.activeFetchMu.Unlock()

			s.fetchingMu.Lock()
			if s.fetching[containerName] {
				s.fetchingMu.Unlock()
				s.activeFetchMu.Lock()
				s.activeFetches--
				s.activeFetchMu.Unlock()
				s.logger.Debug("已经获取容器，跳过重复请求",
					slog.String("container", containerName))

				continue
			}

			s.fetching[containerName] = true
			s.fetchingMu.Unlock()

			go func(name string) {
				defer func() {
					s.fetchingMu.Lock()
					delete(s.fetching, name)
					s.fetchingMu.Unlock()

					s.activeFetchMu.Lock()
					s.activeFetches--
					s.activeFetchMu.Unlock()
				}()

				s.logger.Info("从注册表中获取容器",
					slog.String("container", name))

				chunks, err := s.orasconfig.FetchFromReg(ctx, name, s.orasconfig.ChunkSize)
				if err != nil {
					s.logger.Error("获取容器失败",
						slog.String("container", name),
						slog.Any("error", err))

					return
				}

				s.logger.Info("成功获取容器，发送块",
					slog.String("container", name),
					slog.Int("total_chunks", len(chunks)))

				for _, chunk := range chunks {
					select {
					case s.dataChan <- chunk:
						s.logger.Debug("将容器块发送到 MQTT 流",
							slog.String("container", name),
							slog.Int("chunk", chunk.ChunkIdx),
							slog.Int("total", chunk.TotalChunks))
					case <-ctx.Done():
						return
					}
				}
			}(containerName)
		}
	}
}

func (s *ProxyService) StreamMQTT(ctx context.Context) error {
	containerChunks := make(map[string]int)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case chunk := <-s.dataChan:
			if err := s.pubsub.Publish(ctx, fmt.Sprintf(PubTopic, s.domainID, s.channelID), chunk); err != nil {
				s.logger.Error("发布容器块失败",
					slog.Any("error", err),
					slog.Int("chunk", chunk.ChunkIdx),
					slog.Int("total", chunk.TotalChunks))

				continue
			}

			containerChunks[chunk.AppName]++

			if containerChunks[chunk.AppName] == chunk.TotalChunks {
				s.logger.Info("成功发送所有块",
					slog.String("container", chunk.AppName),
					slog.Int("total_chunks", chunk.TotalChunks))
				delete(containerChunks, chunk.AppName)
			}
		}
	}
}
