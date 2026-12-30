// Package connections records agents connecting and disconnecting, and
// moves the volumes on their instance between monitored and unmonitored.
//
// Events are not ordered and can come twice. When an agent reconnects, the
// disconnect of its old connection can arrive after the connect of its new
// one, so an event only acts on the connection it names.
package connections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// reorder is how late a connect event can be and still be mistaken for a
// new one. Events that fail are delivered again every minute.
const reorder = 10 * time.Minute

// Connections is one replica.
type Connections struct {
	conns   *store.Collection[model.Connection]
	volumes *store.Collection[model.Volume]
}

// New returns a replica.
func New() rt.Runner {
	return &Connections{
		conns:   store.Open[model.Connection](model.Connections),
		volumes: store.Open[model.Volume](model.Volumes),
	}
}

// Run takes connection events until the simulation ends.
func (c *Connections) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.ConnectionEvents, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var ev model.ConnectionEvent
			if err := json.Unmarshal(m.Body, &ev); err != nil {
				rt.Log(ctx).Error("bad event", "err", err)
				_ = queue.Delete(ctx, model.ConnectionEvents, m.Receipt)
				continue
			}
			if err := c.handle(ctx, ev); err != nil {
				rt.Log(ctx).Error("event failed", "instance", ev.Instance, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.ConnectionEvents, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete failed", "err", err)
			}
		}
	}
}

func (c *Connections) handle(ctx context.Context, ev model.ConnectionEvent) error {
	switch ev.Kind {
	case "connect":
		if err := c.connect(ctx, ev); err != nil {
			return err
		}
		return c.flip(ctx, ev.Account, ev.Instance, model.StatusUnmonitored, model.StatusMonitored)
	case "disconnect":
		if _, err := c.conns.Delete(ctx, ev.Account, ev.Instance, store.Eq("connection_id", ev.ConnectionID)); err != nil && !errors.Is(err, store.ErrConditionFailed) {
			return fmt.Errorf("deleting the connection: %w", err)
		}
		// A record that is still there is another connection's: the agent is
		// connected. No record can also mean an earlier delivery of this
		// event deleted it and then failed, so the volumes still move.
		if _, connected, err := c.conns.Get(ctx, ev.Account, ev.Instance, "id"); err != nil {
			return fmt.Errorf("checking for another connection: %w", err)
		} else if connected {
			return nil
		}
		// Agents reconnect within seconds, and events are not ordered: a
		// volume its agent reported on in the last two minutes keeps its
		// status, so a reconnect does not flap it.
		return c.flip(ctx, ev.Account, ev.Instance, model.StatusMonitored, model.StatusUnmonitored, rt.Now(ctx).Add(-2*time.Minute))
	default:
		// It would be unknown again: do not have it delivered forever.
		rt.Log(ctx).Error("unknown kind of connection event; dropping", "kind", ev.Kind, "account", ev.Account, "instance", ev.Instance)
		return nil
	}
}

// connect records the connection, unless the record is already of this one or
// of a newer one. Both times are the same agent's clock, which can be set
// back between them. So an earlier time makes the event a late one only
// shortly after the record was written, and when the times are close.
func (c *Connections) connect(ctx context.Context, ev model.ConnectionEvent) error {
	cur, found, err := c.conns.Get(ctx, ev.Account, ev.Instance)
	if err != nil {
		return fmt.Errorf("reading the connection: %w", err)
	}
	unchanged := store.Missing("rev")
	if found {
		late := cur.ConnectedAt.After(ev.At) && cur.ConnectedAt.Sub(ev.At) < reorder && rt.Now(ctx).Sub(cur.UpdatedAt) < reorder
		if cur.ConnectionID == ev.ConnectionID || late {
			return nil
		}
		unchanged = store.Eq("rev", cur.Rev)
	}
	// If the record changed since, this fails and the event comes back.
	_, err = c.conns.Put(ctx, model.Connection{Account: ev.Account, Instance: ev.Instance, ConnectionID: ev.ConnectionID, ConnectedAt: ev.At}, unchanged)
	if err != nil {
		return fmt.Errorf("recording the connection: %w", err)
	}
	return nil
}

// flip moves the instance's volumes in status from to status to, except
// those reported on after since.
func (c *Connections) flip(ctx context.Context, account, instance string, from, to model.Status, since ...time.Time) error {
	after := ""
	for {
		vols, next, err := c.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", account), store.Eq("attached_to", instance)}, Fields: []string{"id", "status", "last_utilization_at"}, Limit: 1000, After: after})
		if err != nil {
			return fmt.Errorf("reading the instance's volumes: %w", err)
		}
		for _, v := range vols {
			if v.Status != from || (len(since) > 0 && v.LastUtilizationAt.After(since[0])) {
				continue
			}
			// Other services write these records too: change the status
			// only, and only if it and the instance are still the same.
			_, err := c.volumes.Update(ctx, account, v.ID, store.Update{Set: store.Fields{"status": to},
				If: []store.Cond{store.Eq("status", from), store.Eq("attached_to", instance)}})
			if err != nil {
				return fmt.Errorf("marking volume %s %s: %w", v.ID, to, err)
			}
		}
		if next == "" {
			return nil
		}
		after = next
	}
}
