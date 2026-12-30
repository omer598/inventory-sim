// Package dispatcher starts actions on volumes.
//
// It takes action requests from the actions queue, checks that the volume
// can take the action (optimize: a monitored volume; resize: a managed
// one), marks it migrating, and posts the command to the agent on the
// volume's instance. The agent works asynchronously and
// reports on the agent-reports queue, which the status writer records.
package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"inventory/infra/agentapi"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// errChanged: the volume's record changed while a request for it was handled.
var errChanged = errors.New("the volume's record changed meanwhile")

// Dispatcher is one replica.
type Dispatcher struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
}

// New returns a replica.
func New() rt.Runner {
	return &Dispatcher{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes action requests until the simulation ends.
func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.Actions, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		if len(msgs) == 0 {
			continue
		}
		var receipts []string
		for _, m := range msgs {
			var req model.ActionRequest
			if err := json.Unmarshal(m.Body, &req); err != nil {
				rt.Log(ctx).Error("bad request", "err", err)
				receipts = append(receipts, m.Receipt)
				continue
			}
			if err := d.handle(ctx, req); err != nil {
				rt.Log(ctx).Error("dispatch failed", "action", req.ActionID, "volume", req.VolumeID, "err", err)
				continue // it comes back after the visibility timeout
			}
			receipts = append(receipts, m.Receipt)
		}
		if len(receipts) == 0 {
			continue
		}
		if err := queue.DeleteBatch(ctx, model.Actions, receipts); err != nil {
			rt.Log(ctx).Warn("delete failed", "err", err)
		}
	}
}

func (d *Dispatcher) handle(ctx context.Context, req model.ActionRequest) error {
	log := rt.Log(ctx).With("action", req.ActionID, "volume", req.VolumeID)
	vol, found, err := d.volumes.Get(ctx, req.Account, req.VolumeID)
	if err != nil {
		return fmt.Errorf("reading the volume: %w", err)
	}
	if !found {
		log.Info("no such volume; dropping")
		return nil
	}
	var want model.Status
	switch req.Kind {
	case model.KindOptimize:
		want = model.StatusMonitored
	case model.KindResize:
		want = model.StatusManaged
	default:
		log.Error("unknown kind of action; dropping", "kind", req.Kind)
		return nil
	}
	if vol.Status != want {
		log.Info("volume cannot take the action; dropping", "kind", req.Kind, "status", vol.Status)
		return nil
	}

	// The agent runs one action per instance at a time.
	busy, err := d.instanceBusy(ctx, req.Account, vol.AttachedTo)
	if err != nil {
		return fmt.Errorf("checking whether the instance is busy: %w", err)
	}
	if busy {
		req.Attempt++
		body, _ := json.Marshal(req)
		log.Info("instance busy; retrying later", "attempt", req.Attempt)
		if err := queue.Send(ctx, model.Actions, queue.Entry{Body: body, Delay: time.Minute}); err != nil {
			return fmt.Errorf("sending the request again for later: %w", err)
		}
		return nil
	}
	if _, connected, err := d.connections.Get(ctx, req.Account, vol.AttachedTo); err != nil {
		return fmt.Errorf("reading the connection: %w", err)
	} else if !connected {
		log.Info("agent not connected; dropping")
		return nil
	}

	prevStatus, prevAction := vol.Status, vol.ActionID
	// Other services, and the collector, write this record too: write only
	// the mark, and only if the volume is still the one checked above.
	res, err := d.volumes.Update(ctx, req.Account, req.VolumeID, store.Update{
		Set: store.Fields{"status": model.StatusMigrating, "progress": 0, "action_id": req.ActionID, "action_at": rt.Now(ctx)},
		If:  []store.Cond{store.Eq("status", want), store.Eq("attached_to", vol.AttachedTo)}})
	if err != nil {
		return fmt.Errorf("marking the volume migrating: %w", err)
	}
	if !res.Matched {
		return errChanged // the request comes back, and is judged by the new record
	}

	body, _ := json.Marshal(model.Command{ActionID: req.ActionID, Kind: req.Kind, VolumeID: req.VolumeID,
		SizeGiB: req.SizeGiB, IOPS: req.IOPS, Throughput: req.Throughput})
	err = agentapi.Post(ctx, req.Account, vol.AttachedTo, body)
	if err == nil {
		log.Info("dispatched")
		return nil
	}
	// The agent did not take it: undo the mark so the volume can be picked again.
	// If the mark is gone, the action's end was recorded meanwhile: it stays.
	_, uerr := d.volumes.Update(ctx, req.Account, req.VolumeID, store.Update{
		Set: store.Fields{"status": prevStatus, "action_id": prevAction},
		If:  []store.Cond{store.Eq("status", model.StatusMigrating), store.Eq("action_id", req.ActionID)}})
	if uerr != nil {
		return fmt.Errorf("undoing the mark after a failed post (%v): %w", err, uerr)
	}
	if errors.Is(err, agentapi.ErrGone) {
		log.Info("agent gone; dropping")
		return nil
	}
	return fmt.Errorf("posting the command to the agent: %w", err)
}

// instanceBusy reports whether another volume on the instance is migrating.
func (d *Dispatcher) instanceBusy(ctx context.Context, account, instance string) (bool, error) {
	after := ""
	for {
		vols, next, err := d.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account), store.Eq("status", model.StatusMigrating)}, Limit: 1000, After: after})
		if err != nil {
			return false, err
		}
		for _, v := range vols {
			if v.AttachedTo == instance {
				return true, nil
			}
		}
		if next == "" {
			return false, nil
		}
		after = next
	}
}
