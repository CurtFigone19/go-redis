package redis

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/hashtag"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

var TxPipelineCrossSlotError = errors.New("redis: TxPipeline contains commands targeting different slots/nodes")

// ClusterClient is a Redis Cluster client representing a pool of zero or
// more underlying connections. It's safe for concurrent use by multiple
// goroutines.
type ClusterClient struct {
	*clusterClient
}

type clusterClient struct {
	opt *ClusterOptions

	ctx context.Context

	state          *clusterStateHolder
	cmdsInfoCache  *cmdsInfoCache
	retryBackoff   func(attempt int) time.Duration
	_closed        uint32

	hooks chain
}

func NewClusterClient(opt *ClusterOptions) *ClusterClient {
	client := &clusterClient{
		opt:          opt,
		ctx:          context.Background(),
		retryBackoff: internal.RetryBackoff(opt.MinRetryBackoff, opt.MaxRetryBackoff),
	}
	client.state = newClusterStateHolder(client.loadState)
	client.cmdsInfoCache = newCmdsInfoCache(client.state.randomNode)
	client.initHooks(hooks{
		process:           client.defaultProcess,
		processPipeline:   client.defaultProcessPipeline,
		processTxPipeline: client.defaultProcessTxPipeline,
	})

	return &ClusterClient{
		clusterClient: client,
	}
}

func (c *ClusterClient) Context() context.Context {
	return c.ctx
}

func (c *ClusterClient) WithContext(ctx context.Context) *ClusterClient {
	if ctx == nil {
		panic("nil context")
	}
	clone := *c
	clone.clusterClient = &clusterClient{
		opt:           c.opt,
		ctx:           ctx,
		state:         c.state,
		cmdsInfoCache: c.cmdsInfoCache,
		retryBackoff:  c.retryBackoff,
		hooks:         c.hooks.clone(),
	}
	return &clone
}

func (c *ClusterClient) Options() *ClusterOptions {
	return c.opt
}

func (c *ClusterClient) Close() error {
	if !atomic.CompareAndSwapUint32(&c._closed, 0, 1) {
		return ErrClosed
	}
	return c.state.Close()
}

func (c *ClusterClient) cmdSlot(cmd Cmder) int {
	return cmdSlot(cmd, c.opt.RouteByKeyspace)
}

func cmdSlot(cmd Cmder, routeByKeyspace bool) int {
	if routeByKeyspace {
		// ...
	}
	firstKey := cmd.FirstKey()
	if firstKey == "" {
		return 0
	}
	return hashtag.Slot(firstKey)
}

func (c *ClusterClient) Process(ctx context.Context, cmd Cmder) error {
	return c.hooks.process(ctx, cmd)
}

func (c *ClusterClient) defaultProcess(ctx context.Context, cmd Cmder) error {
	for attempt := 0; attempt <= c.opt.MaxRedirects; attempt++ {
		if attempt > 0 {
			time.Sleep(c.retryBackoff(attempt))
		}

		state, err := c.state.Get(ctx)
		if err != nil {
			return err
		}

		slot := c.cmdSlot(cmd)
		node, err := state.slotNode(slot)
		if err != nil {
			return err
		}

		err = node.Client.Process(ctx, cmd)
		if err == nil {
			return nil
		}

		if internal.IsRetryableError(err, true) {
			continue
		}

		// Handle redirects...
	}
	return nil
}

func (c *ClusterClient) Pipeline() Pipeliner {
	pipe := Pipeline{
		exec: c.processPipeline,
	}
	pipe.init()
	return &pipe
}

func (c *ClusterClient) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.Pipeline().Pipelined(ctx, fn)
}

func (c *ClusterClient) TxPipeline() Pipeliner {
	pipe := TxPipeline{
		exec: c.processTxPipeline,
	}
	pipe.init()
	return &pipe
}

func (c *ClusterClient) TxPipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.TxPipeline().Pipelined(ctx, fn)
}

func (c *ClusterClient) processPipeline(ctx context.Context, cmds []Cmder) error {
	return c.hooks.processPipeline(ctx, cmds)
}

func (c *ClusterClient) defaultProcessPipeline(ctx context.Context, cmds []Cmder) error {
	return c.generalProcessPipeline(ctx, cmds, false)
}

func (c *ClusterClient) processTxPipeline(ctx context.Context, cmds []Cmder) error {
	return c.hooks.processTxPipeline(ctx, cmds)
}

func (c *ClusterClient) defaultProcessTxPipeline(ctx context.Context, cmds []Cmder) error {
	return c.generalProcessPipeline(ctx, cmds, true)
}

func (c *ClusterClient) generalProcessPipeline(
	ctx context.Context, cmds []Cmder, tx bool,
) error {
	var txSlot = -1
	if tx {
		for _, cmd := range cmds {
			if cmd.FirstKey() == "" {
				continue
			}
			slot := c.cmdSlot(cmd)
			if txSlot == -1 {
				txSlot = slot
			} else if slot != txSlot {
				return TxPipelineCrossSlotError
			}
		}
		if txSlot == -1 {
			txSlot = 0
		}
	}

	var err error
	var cmdsMap map[*clusterNode][]Cmder

	for attempt := 0; attempt <= c.opt.MaxRedirects; attempt++ {
		if attempt > 0 {
			time.Sleep(c.retryBackoff(attempt))
		}

		state, err := c.state.Get(ctx)
		if err != nil {
			return err
		}

		cmdsMap = make(map[*clusterNode][]Cmder)
		for _, cmd := range cmds {
			var slot int
			if tx {
				slot = txSlot
			} else {
				slot = c.cmdSlot(cmd)
			}
			node, err := state.slotNode(slot)
			if err != nil {
				return err
			}
			cmdsMap[node] = append(cmdsMap[node], cmd)
		}

		var wg sync.WaitGroup
		var mu sync.Mutex
		for node, cmds := range cmdsMap {
			wg.Add(1)
			go func(node *clusterNode, cmds []Cmder) {
				defer wg.Done()
				