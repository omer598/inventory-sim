package regression

import (
	"fmt"
	"testing"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
	"inventory/infra/wire"
	"inventory/model"
	"inventory/services/connections"
	"inventory/services/discovery"
	"inventory/services/dispatcher"
	"inventory/services/optimizer"
	"inventory/services/statuswriter"
)

var (
	discoverySvc    = rt.Service{Name: "discovery", Replicas: 1, New: discovery.New}
	connectionsSvc  = rt.Service{Name: "connections", Replicas: 1, New: connections.New}
	dispatcherSvc   = rt.Service{Name: "dispatcher", Replicas: 1, New: dispatcher.New}
	optimizerSvc    = rt.Service{Name: "optimizer", Replicas: 1, New: optimizer.New}
	statuswriterSvc = rt.Service{Name: "statuswriter", Replicas: 1, New: statuswriter.New}
)

// rec is a record that agrees with vol.
func rec(id string, status model.Status) model.Volume {
	return model.Volume{Account: acct, ID: id, Region: "r1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large", Status: status}
}

func vol(id string) wire.CloudVolume {
	return wire.CloudVolume{ID: id, Region: "r1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		State: "in-use", AttachedTo: "i-1"}
}

// member is one of an array's volumes, 50 GiB each.
func member(id, src, act string) wire.CloudVolume {
	v := vol(id)
	v.SizeGiB = 50
	v.Tags = map[string]string{cloud.TagManagedBy: "platform", cloud.TagSource: src, cloud.TagArray: act}
	return v
}

func memberRec(id, src, act string) model.Volume {
	r := rec(id, model.StatusMember)
	r.SizeGiB, r.SourceID, r.ArrayID = 50, src, act
	return r
}

// managed is the record of a volume whose array, built by act, has two members.
func managed(id, act string) model.Volume {
	r := rec(id, model.StatusManaged)
	r.ArrayID, r.ActionID, r.Members, r.Progress = act, act, 2, 100
	return r
}

// account is a world with one instance whose agent is connected.
func account(t *testing.T) *world {
	w := newWorld(t)
	w.insts = []wire.CloudInstance{{ID: "i-1", Region: "r1", Type: "m5.large", State: "running"}}
	w.seed(model.Connections, model.Connection{Account: acct, Instance: "i-1", ConnectionID: "c-1", ConnectedAt: w.now.Add(-time.Hour)})
	return w
}

func (w *world) discover() {
	w.t.Helper()
	w.send(model.DiscoveryJobs, 0, model.Job{Account: acct})
	w.run(10*time.Minute, discoverySvc)
}

func (w *world) wantStatus(id string, want model.Status) {
	w.t.Helper()
	if got := w.record(id).Status; got != want {
		w.t.Errorf("%s is %q, want %q", id, got, want)
	}
}

// Discovery: full runs.

func TestDiscoveryCost(t *testing.T) {
	w := account(t)
	w.regions = []string{"r1", "r2", "r3"}
	for i := range 2400 {
		v := vol(fmt.Sprintf("vol-%04d", i))
		v.Region = w.regions[i%3]
		w.vols = append(w.vols, v)
		if i%2 == 0 {
			r := rec(v.ID, model.StatusMonitored)
			r.Region = v.Region
			w.seed(model.Volumes, r)
		}
	}
	w.discover()
	for _, v := range w.vols {
		if w.record(v.ID).Status == "" {
			t.Fatalf("%s was not recorded", v.ID)
		}
	}
	if w.calls["store"] > 40 || w.calls["cloud"] > 20 {
		t.Errorf("%d store calls and %d cloud calls for 2400 volumes", w.calls["store"], w.calls["cloud"])
	}
}

// The billing export bills every record whose updated_at moved.
func TestDiscoveryDoesNotWriteUnchangedVolumes(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.vols = []wire.CloudVolume{vol("vol-1")}
	w.discover()
	if r := w.record("vol-1"); r.Rev != 1 {
		t.Errorf("an unchanged volume was written: rev %d", r.Rev)
	}
}

func TestDiscoveryRecordsChanges(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-grown", model.StatusMonitored))
	w.seed(model.Volumes, rec("vol-gone", model.StatusMonitored))
	grown := vol("vol-grown")
	grown.SizeGiB = 200
	w.vols = []wire.CloudVolume{grown, vol("vol-new")}
	w.discover()
	if r := w.record("vol-grown"); r.SizeGiB != 200 {
		t.Errorf("size %d, want 200", r.SizeGiB)
	}
	w.wantStatus("vol-new", model.StatusMonitored)
	w.wantStatus("vol-gone", model.StatusDeleted)
}

func TestDiscoveryKeepsVolumesOfRegionsItCouldNotList(t *testing.T) {
	for _, code := range []string{wire.ErrCodeUnavailable, wire.ErrCodeThrottled, wire.ErrCodeUnauthorized} {
		t.Run(code, func(t *testing.T) {
			w := account(t)
			w.regions = []string{"r1", "r2"}
			w.regionErr["r2"] = code
			there := rec("vol-r2", model.StatusMonitored)
			there.Region = "r2"
			w.seed(model.Volumes, there)
			w.seed(model.Volumes, rec("vol-gone", model.StatusMonitored))
			w.discover()
			w.wantStatus("vol-r2", model.StatusMonitored)
			w.wantStatus("vol-gone", model.StatusDeleted) // r1 is not held back
		})
	}
}

func TestDiscoveryDoesNotDeleteWhatAListingMisses(t *testing.T) {
	w := account(t)
	w.vols = []wire.CloudVolume{vol("vol-shifted"), vol("vol-young")}
	w.unlisted["vol-shifted"] = true
	w.lagging["vol-young"] = true
	w.seed(model.Volumes, rec("vol-shifted", model.StatusMonitored))
	young := rec("vol-young", model.StatusMember)
	young.CreatedAt, young.UpdatedAt = w.now.Add(-time.Minute), w.now.Add(-time.Minute)
	w.seed(model.Volumes, young)
	w.discover()
	w.wantStatus("vol-shifted", model.StatusMonitored)
	w.wantStatus("vol-young", model.StatusMember)
}

func TestDiscoveryDeletedRecords(t *testing.T) {
	w := account(t)
	w.vols = []wire.CloudVolume{vol("vol-just"), vol("vol-long")}
	just := rec("vol-just", model.StatusDeleted)
	just.UpdatedAt = w.now.Add(-time.Minute)
	w.seed(model.Volumes, just)
	w.seed(model.Volumes, rec("vol-long", model.StatusDeleted))
	w.discover()
	w.wantStatus("vol-just", model.StatusDeleted)   // the listing is stale
	w.wantStatus("vol-long", model.StatusMonitored) // the record is wrong
}

// A job that can never succeed would come back for good.
func TestDiscoveryOfAnAccountWithNoAccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		errs map[string]string
		left int
	}{
		{"no access anywhere", map[string]string{"r1": wire.ErrCodeUnauthorized, "r2": wire.ErrCodeUnauthorized}, 0},
		{"no access, and an outage", map[string]string{"r1": wire.ErrCodeUnauthorized, "r2": wire.ErrCodeUnavailable}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			w.regions = []string{"r1", "r2"}
			w.regionErr = tc.errs
			w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
			w.discover()
			if n := len(w.queues[model.DiscoveryJobs]); n != tc.left {
				t.Errorf("%d jobs left on the queue, want %d", n, tc.left)
			}
			w.wantStatus("vol-1", model.StatusMonitored)
		})
	}
}

// Another service, and the collector, write while discovery works.
func TestDiscoveryKeepsConcurrentWrites(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	grown := vol("vol-1")
	grown.SizeGiB = 200
	w.vols = []wire.CloudVolume{grown}
	once := false
	w.before = func(req *wire.Request) string {
		if !once && req.Store != nil && req.Store.Coll == model.Connections {
			once = true
			w.set("vol-1", wire.Doc{"status": value(model.StatusMigrating), "used_gib": value(77)})
		}
		return ""
	}
	w.discover()
	if r := w.record("vol-1"); r.Status != model.StatusMigrating || r.UsedGiB != 77 {
		t.Errorf("discovery undid a concurrent write: status %q, used %d", r.Status, r.UsedGiB)
	}
}

// An agent that connects while discovery works keeps its volumes monitored.
func TestDiscoveryReadsConnectionsAgainBeforeWriting(t *testing.T) {
	w := account(t)
	conns := w.docs[model.Connections]
	w.docs[model.Connections] = nil
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.vols = []wire.CloudVolume{vol("vol-1")}
	w.after = func(req *wire.Request) string {
		if req.Store != nil && req.Store.Coll == model.Connections {
			w.docs[model.Connections] = conns
		}
		return ""
	}
	w.discover()
	w.wantStatus("vol-1", model.StatusMonitored)
}

func TestDiscoverySurvivesStoreTimeouts(t *testing.T) {
	w := account(t)
	w.vols = []wire.CloudVolume{vol("vol-1")}
	failures := 0
	w.after = func(req *wire.Request) string {
		if req.Op == "store.bulk" && failures == 0 {
			failures++
			return wire.ErrCodeTimeout // applied all the same
		}
		return ""
	}
	w.discover()
	if r := w.record("vol-1"); r.Status != model.StatusMonitored || r.Rev != 1 {
		t.Errorf("status %q, rev %d: want monitored, written once", r.Status, r.Rev)
	}
}

// Discovery: arrays.

// The cloud gives each gp3 member at least 3000 IOPS and 125 MB/s. Recording
// their sum made the optimizer ask for more at every resize.
func TestDiscoveryArrayTotals(t *testing.T) {
	w := account(t)
	r := managed("vol-1", "act-new")
	r.SizeGiB = 80 // the agent has grown the array to 100 since
	w.seed(model.Volumes, r)
	w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-new"), member("m-2", "vol-1", "act-new"), member("m-old", "vol-1", "act-old")}
	w.discover()
	got := w.record("vol-1")
	if got.SizeGiB != 100 {
		t.Errorf("size %d, want 100: the current array's members only", got.SizeGiB)
	}
	if got.IOPS != 3000 || got.Throughput != 125 {
		t.Errorf("IOPS %d and throughput %d, want what the agent reported: 3000 and 125", got.IOPS, got.Throughput)
	}
}

func TestDiscoveryLeavesTotalsOfAnIncompleteArray(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, managed("vol-1", "act-1"))
	w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}
	w.unlisted["m-2"] = true
	w.discover()
	if r := w.record("vol-1"); r.SizeGiB != 100 {
		t.Errorf("size %d, want 100: a member was missing from the listing", r.SizeGiB)
	}
}

// A member that is gone for good must not freeze the size of its array.
func TestDiscoveryArrayThatLostAMember(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, managed("vol-1", "act-1"))
	w.seed(model.Volumes, memberRec("m-1", "vol-1", "act-1"))
	w.seed(model.Volumes, memberRec("m-2", "vol-1", "act-1"))
	w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-1")}
	w.send(model.DiscoveryJobs, 0, model.Job{Account: acct})
	w.run(5*time.Minute, discoverySvc)
	w.wantStatus("m-2", model.StatusDeleted)
	if r := w.record("vol-1"); r.SizeGiB != 50 || r.Members != 1 || r.Status != model.StatusManaged {
		t.Errorf("size %d, %d members, status %q: want 50, 1, managed", r.SizeGiB, r.Members, r.Status)
	}
}

func TestDiscoveryDoesNotDescribeAnArrayByItsOldVolume(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, managed("vol-1", "act-1"))
	old := vol("vol-1") // deleted, still listed
	old.SizeGiB = 999
	old.IOPS = 9999
	w.vols = []wire.CloudVolume{old}
	w.discover()
	if r := w.record("vol-1"); r.SizeGiB != 100 || r.IOPS != 3000 || r.Status != model.StatusManaged {
		t.Errorf("the array's record now describes the volume it replaced: %+v", r)
	}
}

// Discovery: refreshes.

func refresh(id string) model.Refresh {
	return model.Refresh{Account: acct, VolumeID: id, Region: "r1"}
}

// seedArray stores a managed volume and the bare member records the status
// writer inserts, and creates the members in the cloud.
func (w *world) seedArray(id, region string) {
	r := managed(id, "act-"+id)
	r.Region = region
	w.seed(model.Volumes, r)
	for _, m := range []string{id + "-m1", id + "-m2"} {
		w.seed(model.Volumes, model.Volume{Account: acct, ID: m, Region: region, AttachedTo: "i-1", InstanceType: "m5.large",
			Status: model.StatusMember, SourceID: id, ArrayID: "act-" + id})
		v := member(m, id, "act-"+id)
		v.Region = region
		w.vols = append(w.vols, v)
	}
}

func TestRefreshCostDoesNotGrowWithTheRegion(t *testing.T) {
	w := account(t)
	for i := range 2000 {
		w.vols = append(w.vols, vol(fmt.Sprintf("vol-%04d", i)))
	}
	w.seedArray("arr", "r1")
	w.send(model.DiscoveryRefresh, 0, refresh("arr"))
	w.run(30*time.Second, discoverySvc)
	if r := w.record("arr-m1"); r.SizeGiB != 50 || r.Type != "gp3" {
		t.Errorf("the member's record is not complete: %+v", r)
	}
	if w.calls["cloud"] > 2 {
		t.Errorf("%d cloud calls to refresh one array", w.calls["cloud"])
	}
}

func TestRefreshWaitsForMembersTheCloudDoesNotShowYet(t *testing.T) {
	w := account(t)
	w.seedArray("arr", "r1")
	w.lagging["arr-m2"] = true
	w.send(model.DiscoveryRefresh, 0, refresh("arr"))
	w.before = func(*wire.Request) string {
		if w.now.After(w.end.Add(-4 * time.Minute)) {
			w.lagging["arr-m2"] = false
		}
		return ""
	}
	w.run(5*time.Minute, discoverySvc)
	if r := w.record("arr-m2"); r.SizeGiB != 50 {
		t.Errorf("the late member was never recorded: %+v", r)
	}
	if n := len(w.queues[model.DiscoveryRefresh]); n != 0 {
		t.Errorf("%d refreshes left on the queue", n)
	}
}

func TestRefreshOfOneRegionDoesNotHoldBackAnother(t *testing.T) {
	w := account(t)
	w.regions = []string{"r1", "r2"}
	w.regionErr["r2"] = wire.ErrCodeUnavailable
	w.seedArray("arr-down", "r2")
	w.seedArray("arr-up", "r1")
	w.send(model.DiscoveryRefresh, 0, refresh("arr-down"))
	w.send(model.DiscoveryRefresh, 0, refresh("arr-up"))
	w.run(55*time.Second, discoverySvc) // before the first redelivery
	if r := w.record("arr-up-m1"); r.SizeGiB != 50 {
		t.Errorf("the healthy region's array was not refreshed: %+v", r)
	}
}

// Connections.

func (w *world) event(d time.Duration, kind, conn string, at time.Duration) {
	w.send(model.ConnectionEvents, d, model.ConnectionEvent{Kind: kind, Account: acct, Instance: "i-1", ConnectionID: conn, At: w.now.Add(at)})
}

func (w *world) connection() string {
	return w.coll(model.Connections)[acct+"/i-1"]["connection_id"].S
}

func TestLateDisconnectKeepsTheNewConnection(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.event(0, "connect", "c-2", 0)
	w.event(5*time.Second, "disconnect", "c-1", -time.Second)
	w.run(time.Minute, connectionsSvc)
	if got := w.connection(); got != "c-2" {
		t.Errorf("connection %q, want c-2", got)
	}
	w.wantStatus("vol-1", model.StatusMonitored)
}

func TestLateConnectKeepsTheNewConnection(t *testing.T) {
	w := account(t)
	w.event(0, "connect", "c-3", 0)
	w.event(5*time.Second, "connect", "c-2", -time.Minute)
	w.run(time.Minute, connectionsSvc)
	if got := w.connection(); got != "c-3" {
		t.Errorf("connection %q, want c-3", got)
	}
}

func TestDisconnect(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	failures := 0
	w.before = func(req *wire.Request) string { // the first delivery fails after it deleted the record
		if req.Op == "store.find" && failures == 0 {
			failures++
			return wire.ErrCodeUnavailable
		}
		return ""
	}
	w.event(0, "disconnect", "c-1", 0)
	w.run(3*time.Minute, connectionsSvc)
	if got := w.connection(); got != "" {
		t.Errorf("connection %q is still there", got)
	}
	w.wantStatus("vol-1", model.StatusUnmonitored)
}

// Status writer.

// migrating is the record of a volume whose action act started age ago.
func (w *world) migrating(id, array, act string, age time.Duration) model.Volume {
	r := rec(id, model.StatusMigrating)
	if array != "" {
		r = managed(id, array)
		r.Status = model.StatusMigrating
	}
	r.ActionID, r.ActionAt, r.Progress = act, w.now.Add(-age), 40
	return r
}

func (w *world) report(d time.Duration, act, state string, at time.Duration) {
	r := model.Report{Account: acct, Instance: "i-1", ConnectionID: "c-1", ActionID: act, VolumeID: "vol-1", State: state, At: w.now.Add(at)}
	if state == model.ReportRunning || state == model.ReportSucceeded {
		r.Members = []string{"m-1", "m-2"}
	}
	if state == model.ReportSucceeded {
		r.SizeGiB, r.IOPS, r.Throughput = 100, 3000, 125
	}
	w.send(model.AgentReports, d, r)
}

// The agent's clock can be behind the dispatcher's, which stamped the action.
func TestReportsFromAnAgentWhoseClockIsBehind(t *testing.T) {
	for state, want := range map[string]model.Status{
		model.ReportSucceeded: model.StatusManaged,
		model.ReportFailed:    model.StatusMonitored,
		model.ReportPending:   model.StatusMonitored,
		model.ReportRejected:  model.StatusMonitored,
	} {
		t.Run(state, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", 0))
			w.report(0, "act-1", state, -5*time.Second)
			w.run(time.Minute, statuswriterSvc)
			w.wantStatus("vol-1", want)
		})
	}
}

func TestOldReportOfAnotherActionIsDropped(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "act-1", "act-2", time.Minute))
	w.report(0, "act-1", model.ReportFailed, -10*time.Minute)
	w.run(time.Minute, statuswriterSvc)
	w.wantStatus("vol-1", model.StatusMigrating)
}

// The dispatcher posts an action again, under the same id, when a post times
// out. What the agent said of the first post must not end the second.
func TestReportOfAnEarlierAttemptDoesNotEndTheAction(t *testing.T) {
	for _, state := range []string{model.ReportFailed, model.ReportPending, model.ReportRejected} {
		t.Run(state, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", 0))
			w.report(0, "act-1", state, -time.Minute)
			w.run(time.Minute, statuswriterSvc)
			if r := w.record("vol-1"); r.Status != model.StatusMigrating || r.ActionID != "act-1" {
				t.Errorf("status %q, action %q: want migrating, act-1", r.Status, r.ActionID)
			}
		})
	}
	t.Run("succeeded", func(t *testing.T) { // it did run: the attempt does not matter
		w := account(t)
		w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", 0))
		w.report(0, "act-1", model.ReportSucceeded, -time.Minute)
		w.run(time.Minute, statuswriterSvc)
		w.wantStatus("vol-1", model.StatusManaged)
	})
}

func TestLateProgressDoesNotReopenAFinishedAction(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", time.Minute))
	w.report(0, "act-1", model.ReportSucceeded, 0)
	w.report(5*time.Second, "act-1", model.ReportRunning, -time.Second)
	w.run(time.Minute, statuswriterSvc)
	w.wantStatus("vol-1", model.StatusManaged)
}

// Discovery: actions whose end was never recorded.

const stuck = 45 * time.Minute

func TestDiscoveryFinishesActionsThatSucceeded(t *testing.T) {
	for _, array := range []string{"", "act-1"} { // an optimize and a resize
		for _, act := range []string{"act-2", array} { // the post timed out: the record does not name the action
			t.Run(array+"/"+act, func(t *testing.T) {
				w := account(t)
				w.seed(model.Volumes, w.migrating("vol-1", array, act, stuck))
				if array != "" {
					w.seed(model.Volumes, memberRec("m-0", "vol-1", array)) // gone from the cloud
				}
				w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-2"), member("m-2", "vol-1", "act-2")}
				w.vols[0].SizeGiB = 70
				w.seed(model.Volumes, memberRec("m-1", "vol-1", "act-2"))
				w.discover()
				r := w.record("vol-1")
				if r.Status != model.StatusManaged || r.ArrayID != "act-2" || r.ActionID != "act-2" || r.Members != 2 || r.Progress != 100 {
					t.Errorf("not managed by the new array: %+v", r)
				}
				if r.SizeGiB != 120 || r.IOPS != 3000 || r.Throughput != 125 {
					t.Errorf("size %d, IOPS %d, throughput %d: want 120, 3000, 125", r.SizeGiB, r.IOPS, r.Throughput)
				}
			})
		}
	}
}

func TestDiscoveryUndoesActionsThatNeverRan(t *testing.T) {
	detached := vol("vol-1")
	detached.AttachedTo = ""
	for _, tc := range []struct {
		name  string
		array string
		vols  []wire.CloudVolume
		want  model.Status
	}{
		{"optimize", "", []wire.CloudVolume{vol("vol-1")}, model.StatusMonitored},
		{"optimize, detached since", "", []wire.CloudVolume{detached}, model.StatusDetached},
		{"resize", "act-1", []wire.CloudVolume{member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}, model.StatusManaged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, w.migrating("vol-1", tc.array, "act-2", stuck))
			w.vols = tc.vols
			w.discover()
			r := w.record("vol-1")
			if r.Status != tc.want || r.ActionID != tc.array || r.ArrayID != tc.array || r.Progress != 0 {
				t.Errorf("status %q, action %q, array %q, progress %d: want %q as before the action", r.Status, r.ActionID, r.ArrayID, r.Progress, tc.want)
			}
		})
	}
}

// The agent can grow the old array while the volume is marked migrating.
func TestDiscoveryUndoesAResizeOfAnArrayThatGrew(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "act-1", "act-2", stuck))
	w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}
	w.vols[0].SizeGiB = 90
	w.discover()
	w.wantStatus("vol-1", model.StatusManaged)
	if r := w.record("vol-1"); r.SizeGiB != 140 {
		t.Errorf("size %d, want 140", r.SizeGiB)
	}
}

func TestDiscoveryLeavesActionsItCannotJudge(t *testing.T) {
	both := []wire.CloudVolume{member("o-1", "vol-1", "act-1"), member("m-1", "vol-1", "act-2"), member("m-2", "vol-1", "act-2")}
	for _, tc := range []struct {
		name string
		age  time.Duration
		vols []wire.CloudVolume
		prep func(*world)
	}{
		{"still young", 10 * time.Minute, both[1:], nil},
		{"both arrays exist", stuck, both, nil},
		{"nothing exists", stuck, nil, nil},
		{"two new arrays", stuck, append(both[1:3:3], member("x-1", "vol-1", "act-3")), nil},
		{"a recorded member is missing", stuck, both[1:2], func(w *world) {
			w.seed(model.Volumes, memberRec("m-1", "vol-1", "act-2"))
			w.seed(model.Volumes, memberRec("m-2", "vol-1", "act-2"))
		}},
		{"only part of the old array exists", stuck, both[:1], nil},
		{"region not listed", stuck, both[1:], func(w *world) {
			w.regions = []string{"r1", "r2"}
			w.regionErr["r1"] = wire.ErrCodeUnavailable
		}},
		{"a new action started meanwhile", stuck, both[1:], func(w *world) {
			w.before = func(req *wire.Request) string {
				if req.Cloud != nil {
					w.set("vol-1", wire.Doc{"action_id": value("act-9"), "action_at": value(w.now)})
				}
				return ""
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, w.migrating("vol-1", "act-1", "act-2", tc.age))
			w.vols = tc.vols
			if tc.prep != nil {
				tc.prep(w)
			}
			w.discover()
			if r := w.record("vol-1"); r.Status != model.StatusMigrating || r.ArrayID != "act-1" {
				t.Errorf("status %q, array %q: want it left alone", r.Status, r.ArrayID)
			}
		})
	}
}

// However many regions an account has, a few are listed at a time, and all
// of them are.
func TestDiscoveryLimitsTheRegionsItListsAtOnce(t *testing.T) {
	w := account(t)
	w.regions = nil
	for i := range 60 {
		v := vol(fmt.Sprintf("vol-%02d", i))
		v.Region = fmt.Sprintf("r%d", i)
		w.regions = append(w.regions, v.Region)
		w.vols = append(w.vols, v)
	}
	w.discover()
	for _, v := range w.vols {
		if w.record(v.ID).Region != v.Region {
			t.Errorf("%s of %s was not recorded", v.ID, v.Region)
		}
	}
	for _, g := range w.groups {
		if g.peak > 20 {
			t.Errorf("%d regions at once, want at most 20", g.peak)
		}
	}
}
