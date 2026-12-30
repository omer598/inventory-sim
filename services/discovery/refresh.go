package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// maxRefreshes is how many times a refresh is tried while the cloud does
// not show the whole array yet. After that, it is left to the next full run.
const maxRefreshes = 5

// refreshes takes refresh requests until the simulation ends.
func (d *Discovery) refreshes(ctx context.Context) {
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryRefresh, queue.MaxBatch, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		var accounts []string
		wanted := map[string][]string{} // account to managed volume ids
		reqs := make([]model.Refresh, len(msgs))
		for i, m := range msgs {
			r := &reqs[i]
			if err := json.Unmarshal(m.Body, r); err != nil {
				rt.Log(ctx).Error("bad refresh", "err", err)
				*r = model.Refresh{}
				continue // nothing waits for it: deleted below
			}
			if wanted[r.Account] == nil {
				accounts = append(accounts, r.Account)
			}
			if !slices.Contains(wanted[r.Account], r.VolumeID) {
				wanted[r.Account] = append(wanted[r.Account], r.VolumeID)
			}
		}
		waiting := map[[2]string]bool{} // account and volume to try again
		for _, account := range accounts {
			again, err := d.refresh(ctx, account, wanted[account])
			if err != nil {
				rt.Log(ctx).Error("refresh failed", "account", account, "err", err)
				again = wanted[account]
			}
			for _, id := range again {
				waiting[[2]string{account, id}] = true
			}
		}
		var receipts []string
		for i, m := range msgs {
			if waiting[[2]string{reqs[i].Account, reqs[i].VolumeID}] {
				if m.ReceiveCount < maxRefreshes {
					continue // it comes back after the visibility timeout
				}
				rt.Log(ctx).Warn("refresh given up", "account", reqs[i].Account, "volume", reqs[i].VolumeID)
			}
			receipts = append(receipts, m.Receipt)
		}
		if len(receipts) == 0 {
			continue
		}
		err = retry(ctx, func() error { return queue.DeleteBatch(ctx, model.DiscoveryRefresh, receipts) })
		if err != nil {
			rt.Log(ctx).Warn("delete refreshes failed", "err", err)
		}
	}
}

// refresh completes the records of these managed volumes' members, and
// brings the volumes' sizes in step. It returns the volumes whose members
// the cloud does not all show yet.
func (d *Discovery) refresh(ctx context.Context, account string, ids []string) ([]string, error) {
	start := rt.Now(ctx)
	found, err := d.recordsByID(ctx, account, ids)
	if err != nil {
		return nil, fmt.Errorf("reading the managed volumes: %w", err)
	}
	var managed []model.Volume
	byID := map[string]model.Volume{}
	for _, r := range found {
		// Any other status: a newer action has the volume, and asks for a
		// refresh of its own when it is done.
		if r.Status == model.StatusManaged {
			managed = append(managed, r)
			byID[r.ID] = r
		}
	}
	if len(managed) == 0 {
		return nil, nil
	}
	members, err := findIn(ctx, d.volumes, recordFields(), account, "source_id", recordIDs(managed))
	if err != nil {
		return nil, fmt.Errorf("reading the members: %w", err)
	}

	inv := newInventory(managed)
	inRegion := map[string][]string{} // region to the ids of the members there
	var regions []string
	for _, m := range members {
		src := byID[m.SourceID]
		if m.ArrayID != src.ArrayID || m.Status == model.StatusDeleted {
			continue
		}
		inv.addRecords([]model.Volume{m})
		if inRegion[src.Region] == nil {
			regions = append(regions, src.Region)
		}
		inRegion[src.Region] = append(inRegion[src.Region], m.ID)
		if m.AttachedTo == src.AttachedTo && src.InstanceType != "" {
			inv.types[src.AttachedTo] = src.InstanceType
		}
	}
	for _, region := range regions {
		scan, err := inv.describeMembers(ctx, account, region, inRegion[region])
		if err != nil {
			// Its arrays stay incomplete, so they are tried again below.
			rt.Log(ctx).Warn("region not refreshed", "account", account, "region", region, "err", err)
			continue
		}
		inv.addScan(scan)
	}

	var ops []store.Op
	for _, v := range inv.vols {
		if op, ok := inv.saveOp(account, v, nil); ok { // members: no connection decides their status
			ops = append(ops, op)
		}
	}
	saved, err := d.write(ctx, append(ops, inv.totalsOps(account)...))
	if err != nil {
		return nil, err
	}
	var again []string
	arrays := inv.arrays()
	for _, r := range managed {
		if !arrays[[2]string{r.ID, r.ArrayID}].complete(r) {
			again = append(again, r.ID)
		}
	}
	rt.Log(ctx).Info("refresh done", "account", account, "volumes", len(ids), "members", len(inv.vols), "saved", saved,
		"waiting", len(again), "took", rt.Now(ctx).Sub(start))
	return again, nil
}

// describeMembers describes the volumes with these ids, and those of their
// instances whose type is not known yet.
func (inv *inventory) describeMembers(ctx context.Context, account, region string, ids []string) (regionScan, error) {
	s := regionScan{region: region}
	var err error
	s.vols, err = describeByID(ctx, account, region, ids)
	if err != nil {
		return s, fmt.Errorf("describing the members: %w", err)
	}
	if unknown := inv.untyped(s.vols); len(unknown) > 0 {
		s.insts, err = pages(ctx, func(p cloud.Page) ([]cloud.Instance, string, error) {
			return cloud.DescribeInstances(ctx, account, region, unknown, p)
		})
		if err != nil {
			return s, fmt.Errorf("describing the members' instances: %w", err)
		}
	}
	return s, nil
}

// untyped returns the instances vols are attached to whose type is unknown.
func (inv *inventory) untyped(vols []cloud.Volume) []string {
	return slices.DeleteFunc(attachedTo(vols), func(id string) bool { return inv.types[id] != "" })
}
