// Package discovery keeps the inventory in step with the cloud.
//
// Every 10 minutes, for each account, it reads the account's live records,
// lists every volume in every region the account uses, and compares the two
// in memory. It writes only what differs: new volumes, changed fields,
// volumes that are gone, and managed volumes whose size or instance is out of
// step with their array.
//
// Between runs, it refreshes one managed volume's array when the status
// writer asks: it describes the volume's members by id, completes their
// records, and brings the volume's size in step.
//
// It also ends actions whose end was never recorded, which would leave their
// volume migrating for good: see recover.go.
//
// Every write names only the fields it changes and is conditional on the
// values the comparison was based on, so it never undoes what another
// service, or the other replica, wrote in the meantime. A write that loses
// such a race is dropped: the next run compares again. A volume that did not
// change is not written at all: every write moves updated_at, and the
// billing export bills the records whose updated_at moved.
package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Discovery is one replica.
type Discovery struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
}

// New returns a replica.
func New() rt.Runner {
	return &Discovery{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes discovery jobs, and refresh requests, until the simulation ends.
func (d *Discovery) Run(ctx context.Context) error {
	rt.Go(ctx, "refresh", d.refreshes)
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryJobs, 1, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var job model.Job
			if err := json.Unmarshal(m.Body, &job); err != nil {
				rt.Log(ctx).Error("bad job", "err", err)
				d.done(ctx, model.DiscoveryJobs, m)
				continue
			}
			if err := d.discover(ctx, job.Account); err != nil {
				// Leave the job: it comes back after the visibility timeout.
				rt.Log(ctx).Error("discovery failed", "account", job.Account, "err", err)
				continue
			}
			d.done(ctx, model.DiscoveryJobs, m)
		}
	}
}

// done deletes a handled message.
func (d *Discovery) done(ctx context.Context, name string, m queue.Message) {
	err := retry(ctx, func() error { return queue.Delete(ctx, name, m.Receipt) })
	if err != nil {
		rt.Log(ctx).Warn("delete message failed", "queue", name, "err", err)
	}
}

// discover brings one account's records in step with the cloud.
func (d *Discovery) discover(ctx context.Context, account string) error {
	start := rt.Now(ctx)
	log := rt.Log(ctx).With("account", account)
	log.Info("discovery started")

	var regions []string
	err := retry(ctx, func() error {
		var err error
		regions, err = cloud.Regions(ctx, account)
		return err
	})
	if err != nil {
		return fmt.Errorf("listing the regions: %w", err)
	}

	// The records come before the listing. A record this run knows about
	// and the listing lacks then existed before the listing did.
	recs, err := d.liveRecords(ctx, account)
	if err != nil {
		return fmt.Errorf("reading the live records: %w", err)
	}
	readTook := rt.Now(ctx).Sub(start)

	scans, err := scanRegions(ctx, account, regions)
	if err != nil {
		return fmt.Errorf("scanning the regions: %w", err)
	}
	inv := newInventory(recs)
	skipped := 0
	var failed error // the first failure that may pass
	for _, s := range scans {
		if s.err != nil {
			// Its volumes are unknown, not gone: this run leaves them alone.
			skipped++
			if errors.Is(s.err, cloud.ErrUnauthorized) {
				log.Info("no access to region", "region", s.region)
				continue
			}
			log.Warn("region not scanned", "region", s.region, "err", s.err)
			if failed == nil {
				failed = s.err
			}
			continue
		}
		inv.addScan(s)
	}
	if len(regions) > 0 && skipped == len(regions) {
		if failed != nil {
			return fmt.Errorf("no region could be scanned: %w", failed)
		}
		// Trying again would not help: the next run sees whether access is back.
		log.Warn("no access to any region", "regions", len(regions))
		return nil
	}
	scanTook := rt.Now(ctx).Sub(start) - readTook

	// Listed volumes without a live record are new, or recorded since, or
	// recorded as deleted.
	others, err := d.recordsByID(ctx, account, inv.unknownIDs())
	if err != nil {
		return fmt.Errorf("reading the records of new volumes: %w", err)
	}
	inv.addRecords(others)
	for _, r := range others { // liveRecords reads only the statuses it knows
		if !r.Status.Known() {
			log.Error("record with an unknown status; leaving it alone", "volume", r.ID, "status", r.Status)
		}
	}

	conns, err := d.connected(ctx, account)
	if err != nil {
		return fmt.Errorf("reading the connections: %w", err)
	}
	saved, err := d.save(ctx, account, inv, inv.vols, conns)
	if err != nil {
		return fmt.Errorf("saving the volumes: %w", err)
	}
	deleted, err := d.sweep(ctx, account, inv)
	if err != nil {
		return fmt.Errorf("marking gone volumes deleted: %w", err)
	}
	vanished, err := d.sweepReplaced(ctx, account, inv)
	if err != nil {
		return fmt.Errorf("marking replaced volumes deleted: %w", err)
	}
	deleted += vanished
	recovered, err := d.recoverActions(ctx, account, inv)
	if err != nil {
		return fmt.Errorf("ending overdue actions: %w", err)
	}
	if err := d.dropLostMembers(ctx, account, inv); err != nil {
		return fmt.Errorf("correcting arrays that lost members: %w", err)
	}
	resized, err := d.write(ctx, inv.totalsOps(account))
	if err != nil {
		return fmt.Errorf("updating the arrays' totals: %w", err)
	}
	log.Info("discovery done", "volumes", len(inv.vols), "saved", saved, "deleted", deleted, "resized", resized, "recovered", recovered,
		"regions", len(regions), "skipped", skipped, "read", readTook, "scan", scanTook, "took", rt.Now(ctx).Sub(start))
	return nil
}

// save writes the volumes that are new or differ from their records, and
// returns how many it wrote.
func (d *Discovery) save(ctx context.Context, account string, inv *inventory, vols []cloud.Volume, conns map[string]bool) (int, error) {
	var changed []cloud.Volume
	for _, v := range vols {
		if _, ok := inv.saveOp(account, v, conns); ok {
			changed = append(changed, v)
		}
	}
	saved := 0
	for len(changed) > 0 {
		n := min(len(changed), store.MaxBulkOps)
		batch := changed[:n]
		changed = changed[n:]
		// An agent may have connected or left since conns was read. Read
		// the connections these volumes depend on again, right before the
		// write, so it does not undo what the connections service did.
		fresh, err := d.connectedTo(ctx, account, attachedTo(batch))
		if err != nil {
			return saved, fmt.Errorf("reading the connections again: %w", err)
		}
		var ops []store.Op
		for _, v := range batch {
			if op, ok := inv.saveOp(account, v, fresh); ok {
				ops = append(ops, op)
			}
		}
		w, err := d.write(ctx, ops)
		saved += w
		if err != nil {
			return saved, err
		}
	}
	return saved, nil
}

// sweep marks deleted the records whose volumes are gone from the cloud.
func (d *Discovery) sweep(ctx context.Context, account string, inv *inventory) (int, error) {
	// Few records are missing from the listing, so they are read again in
	// full rather than reading every record's region up front.
	recs, err := d.recordsByID(ctx, account, inv.unlistedIDs())
	if err != nil {
		return 0, fmt.Errorf("reading the unlisted records: %w", err)
	}
	deleted := 0
	for _, region := range inv.regions {
		missing := missingFrom(region, recs)
		for len(missing) > 0 {
			n := min(len(missing), cloud.MaxIDs)
			batch := missing[:n]
			missing = missing[n:]
			// Ask for them by name before giving them up: a listing is read
			// page by page while the volumes change.
			still, err := describeByID(ctx, account, region, recordIDs(batch))
			if err != nil {
				if errors.Is(err, rt.ErrJobTimeout) {
					return deleted, fmt.Errorf("confirming that volumes in %s are gone: %w", region, err)
				}
				rt.Log(ctx).Warn("sweep skipped", "account", account, "region", region, "err", err)
				break
			}
			w, err := d.write(ctx, deleteOps(account, batch, still))
			deleted += w
			if err != nil {
				return deleted, err
			}
		}
	}
	return deleted, nil
}

// dropLostMembers corrects the member count of the arrays that lost a member
// for good. Until then they look like arrays the listing does not show in
// full, whose sizes totalsOps leaves alone. It runs after sweep, which
// confirms that a volume is gone before it marks its record deleted.
func (d *Discovery) dropLostMembers(ctx context.Context, account string, inv *inventory) error {
	short := inv.shortArrays()
	if len(short) == 0 {
		return nil
	}
	members, err := findIn(ctx, d.volumes, []string{"id", "source_id", "array_id", "status"}, account, "source_id", short)
	if err != nil {
		return fmt.Errorf("reading the members: %w", err)
	}
	ops, ids := inv.lostMemberOps(account, members)
	if len(ops) == 0 {
		return nil
	}
	rt.Log(ctx).Warn("arrays lost members", "account", account, "volumes", ids)
	_, err = d.write(ctx, ops)
	return err
}
