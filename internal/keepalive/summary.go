package keepalive

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"
)

// ErrNodeNotFound is returned when a summary asks for a node that does not exist.
var ErrNodeNotFound = errors.New("节点不存在")

// SummaryLimit clamps the requested window: one day minimum, ten years maximum.
func SummaryLimit(days int) int {
	if days <= 0 {
		return 1
	}
	if days > 3650 {
		return 3650
	}
	return days
}

// SummaryDays clamps a requested window the same way reports do, so the panel
// and the Telegram digest never disagree about what "30 天" means.
func (r *Runner) SummaryDays(days int) int { return SummaryLimit(days) }

// NodeSummary reads what one stored node's account has actually played inside
// the last `days` days. It is the answer to "did the keepalive account really
// play something, and what did it play?" — read from the upstream itself, using
// the same impersonated identity the proxy presents.
func (r *Runner) NodeSummary(ctx context.Context, nodeName string, days int) (upstream.NodeSummary, error) {
	if r.store == nil {
		return upstream.NodeSummary{}, errors.New("存储未初始化")
	}
	node, err := r.store.GetNode(ctx, uidAdmin, nodeName)
	if err != nil {
		return upstream.NodeSummary{}, err
	}
	if node == nil {
		return upstream.NodeSummary{}, ErrNodeNotFound
	}
	return r.SummaryForNode(ctx, *node, days), nil
}

// now returns the runner's clock (injectable in tests).
func (r *Runner) nowTime() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// SummaryForNode builds the summary for a node value the caller already has.
func (r *Runner) SummaryForNode(ctx context.Context, node storage.Node, days int) upstream.NodeSummary {
	days = SummaryLimit(days)
	to := r.nowTime()
	return r.SummaryForNodeRange(ctx, node, to.AddDate(0, 0, -days), to)
}

// SummaryForNodeRange builds the summary for one node over an explicit window,
// so callers (report scheduler, panel preview) can align it with their own stats.
func (r *Runner) SummaryForNodeRange(ctx context.Context, node storage.Node, from, to time.Time) upstream.NodeSummary {
	c := r.clientFor(node, storage.KeepaliveRule{})
	return c.PlaybackSummaryRange(ctx, node.KeepaliveUser, node.KeepalivePass, from, to)
}

// summaryNodes keeps only nodes that can actually answer a summary request.
func summaryNodes(nodes []storage.Node) []storage.Node {
	eligible := make([]storage.Node, 0, len(nodes))
	for _, node := range nodes {
		if node.KeepaliveUser == "" || node.KeepalivePass == "" {
			continue
		}
		if nodeTarget(node) == "" {
			continue
		}
		eligible = append(eligible, node)
	}
	return eligible
}

// collectSummaries runs fetch for every node with a bounded worker pool and
// keeps the input order. A panic in one worker becomes that node's error.
func collectSummaries(ctx context.Context, eligible []storage.Node, days int, fetch func(context.Context, storage.Node) upstream.NodeSummary) []upstream.NodeSummary {
	out := make([]upstream.NodeSummary, len(eligible))
	if len(eligible) == 0 {
		return out
	}
	// A report covers every node; reading them one after another multiplies
	// every upstream timeout. A small worker pool keeps order while bounding
	// simultaneous logins to one server.
	const workers = 4
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i, node := range eligible {
		wg.Add(1)
		go func(i int, node storage.Node) {
			defer wg.Done()
			defer func() {
				if p := recover(); p != nil {
					out[i] = upstream.NodeSummary{Node: node.Name, Days: days, Error: fmt.Sprintf("汇总读取异常: %v", p)}
				}
			}()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				out[i] = upstream.NodeSummary{Node: node.Name, Days: days, Error: "汇总读取已取消: " + ctx.Err().Error()}
				return
			}
			defer func() { <-sem }()
			if err := ctx.Err(); err != nil {
				out[i] = upstream.NodeSummary{Node: node.Name, Days: days, Error: "汇总读取已取消: " + err.Error()}
				return
			}
			out[i] = fetch(ctx, node)
		}(i, node)
	}
	wg.Wait()
	return out
}

// AllNodeSummaries collects one summary per node that has keepalive credentials.
// Failures stay inside each summary so a report can render the rest.
func (r *Runner) AllNodeSummaries(ctx context.Context, nodes []storage.Node, days int) []upstream.NodeSummary {
	days = SummaryLimit(days)
	eligible := summaryNodes(nodes)
	return collectSummaries(ctx, eligible, days, func(ctx context.Context, node storage.Node) upstream.NodeSummary {
		return r.SummaryForNode(ctx, node, days)
	})
}

// AllNodeSummariesRange collects one summary per node over an explicit window.
// The Telegram report uses this so its account block covers exactly the same
// period as its proxy statistics (which end at the report slot, not at "now").
func (r *Runner) AllNodeSummariesRange(ctx context.Context, nodes []storage.Node, from, to time.Time) []upstream.NodeSummary {
	eligible := summaryNodes(nodes)
	days := int(to.Sub(from).Hours()/24 + 0.5)
	if days <= 0 {
		days = 1
	}
	return collectSummaries(ctx, eligible, days, func(ctx context.Context, node storage.Node) upstream.NodeSummary {
		return r.SummaryForNodeRange(ctx, node, from, to)
	})
}
