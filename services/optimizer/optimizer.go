// Package optimizer picks volumes to replace and arrays to resize, and asks
// the dispatcher to start them.
//
// About every 10 minutes, for each account that has it on, it picks up to
// the account's MaxPerRun monitored volumes of at least MinSizeGiB and
// sends an optimize request for each: an array sized to the volume's data,
// with the volume's IOPS and throughput. And it sends a resize request for
// every managed volume whose data has outgrown its array, or shrunk well
// below it: a new array sized to the data, with the same IOPS and
// throughput.
package optimizer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Optimizer is one replica.
type Optimizer struct {
	volumes  *store.Collection[model.Volume]
	accounts *store.Collection[model.AccountConfig]
}

// New returns a replica.
func New() rt.Runner {
	return &Optimizer{
		volumes:  store.Open[model.Volume](model.Volumes),
		accounts: store.Open[model.AccountConfig](model.Accounts),
	}
}

// Run takes optimizer jobs until the simulation ends.
func (o *Optimizer) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.OptimizerJobs, 1, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var job model.Job
			err := json.Unmarshal(m.Body, &job)
			if err != nil {
				rt.Log(ctx).Error("bad job", "err", err) // nothing to run for it: deleted below
			} else {
				err = o.run(ctx, job.Account)
				if err != nil {
					rt.Log(ctx).Error("optimizer failed", "account", job.Account, "err", err)
					continue
				}
			}
			if err := queue.Delete(ctx, model.OptimizerJobs, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete job failed", "err", err)
			}
		}
	}
}

func (o *Optimizer) run(ctx context.Context, account string) error {
	cfg, found, err := o.accounts.Get(ctx, account, account)
	if err != nil {
		return fmt.Errorf("reading the account's settings: %w", err)
	}
	if !found || !cfg.AutoOptimize {
		rt.Log(ctx).Info("optimizer is off", "account", account)
		return nil
	}
	// The fields used below, and no others: the records are most of what the
	// services read from the store.
	fields := []string{"id", "status", "size_gib", "iops", "throughput", "attached_to", "used_gib"}
	var vols []model.Volume
	after := ""
	for {
		page, next, err := o.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account)}, Fields: fields, Limit: 1000, After: after})
		if err != nil {
			return fmt.Errorf("reading the account's volumes: %w", err)
		}
		vols = append(vols, page...)
		if next == "" {
			break
		}
		after = next
	}
	picked, resized := 0, 0
	for _, v := range vols {
		req := model.ActionRequest{ActionID: rt.NewID(ctx, "act"), Account: account, VolumeID: v.ID,
			IOPS: v.IOPS, Throughput: v.Throughput, RequestedAt: rt.Now(ctx)}
		switch {
		case v.Status == model.StatusManaged && v.UsedGiB > 0 && v.SizeGiB > 0:
			fill := float64(v.UsedGiB) / float64(v.SizeGiB)
			if fill >= minFill && fill <= maxFill {
				continue
			}
			req.Kind, req.SizeGiB = model.KindResize, arraySize(v.UsedGiB)
			if req.SizeGiB == v.SizeGiB {
				continue
			}
			resized++
		case v.Status == model.StatusMonitored && picked < cfg.MaxPerRun && v.AttachedTo != "" && v.SizeGiB >= cfg.MinSizeGiB && v.UsedGiB > 0:
			req.Kind, req.SizeGiB = model.KindOptimize, arraySize(v.UsedGiB)
			picked++
		default:
			continue
		}
		body, _ := json.Marshal(req)
		if err := queue.Send(ctx, model.Actions, queue.Entry{Body: body}); err != nil {
			return fmt.Errorf("requesting %s of volume %s: %w", req.Kind, v.ID, err)
		}
	}
	rt.Log(ctx).Info("optimizer done", "account", account, "optimize", picked, "resize", resized, "volumes", len(vols))
	return nil
}

// An array is resized when its data fills less than minFill or more than
// maxFill of it, to an array the data fills to targetFill.
const (
	minFill    = 0.35
	maxFill    = 0.8
	targetFill = 0.6
)

// arraySize is the size of an array for used GiB of data: in steps of 10 GiB.
func arraySize(used int) int {
	return max(20, int(math.Ceil(float64(used)/targetFill/10))*10)
}
