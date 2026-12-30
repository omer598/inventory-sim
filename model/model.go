// Package model holds the records in the store and the messages on the
// queues. Every service uses it.
package model

import "time"

// Collections in the store.
const (
	Volumes     = "volumes"
	Connections = "connections"
	Accounts    = "accounts"
)

// Queues.
const (
	DiscoveryJobs    = "discovery-jobs"    // one message per account every 10 minutes
	OptimizerJobs    = "optimizer-jobs"    // one message per account every 10 minutes
	Actions          = "actions"           // action requests, for the dispatcher
	AgentReports     = "agent-reports"     // FIFO, grouped by agent connection
	ConnectionEvents = "connection-events" // agent connects and disconnects
	DiscoveryRefresh = "discovery-refresh" // managed volumes whose arrays to refresh, from the status writer
)

// Status is a volume record's status.
type Status string

// Statuses.
const (
	// StatusUnmonitored: attached to an instance with no connected agent.
	StatusUnmonitored Status = "unmonitored"
	// StatusMonitored: attached to an instance whose agent is connected.
	StatusMonitored Status = "monitored"
	// StatusDetached: not attached to any instance.
	StatusDetached Status = "detached"
	// StatusMigrating: an action is running: the agent is replacing the
	// volume with an array of member volumes, or a managed volume's array
	// with a new one.
	StatusMigrating Status = "migrating"
	// StatusManaged: replaced. The cloud volume is gone; its array of
	// members holds the data.
	StatusManaged Status = "managed"
	// StatusMember: a volume the platform created for a managed volume's
	// array.
	StatusMember Status = "member"
	// StatusDeleted: the volume no longer exists.
	StatusDeleted Status = "deleted"
)

// Known reports whether s is one of the statuses above. Add a new one here
// too: discovery leaves a record alone when it does not know its status.
func (s Status) Known() bool {
	switch s {
	case StatusUnmonitored, StatusMonitored, StatusDetached, StatusMigrating, StatusManaged, StatusMember, StatusDeleted:
		return true
	default:
		return false
	}
}

// Volume is a volume record, keyed by (Account, ID).
//
// A managed volume's SizeGiB, IOPS and Throughput describe its current
// array: the member volumes whose ArrayID is the managed volume's. The
// status writer records them from the agent's report when an action
// succeeds. When the agent grows the array on its own, discovery brings
// SizeGiB in step, and only it: the members' IOPS and throughput do not add
// up to the array's, because the cloud gives each at least a minimum. The optimizer sizes each new array from them: it keeps the
// volume's IOPS and throughput, and sizes the capacity to UsedGiB.
type Volume struct {
	Account      string `store:"account"`
	ID           string `store:"id"`
	Region       string `store:"region"`
	SizeGiB      int    `store:"size_gib"`
	Type         string `store:"type"`
	IOPS         int    `store:"iops"`
	Throughput   int    `store:"throughput"`
	AttachedTo   string `store:"attached_to"`
	InstanceType string `store:"instance_type"`
	SourceID     string `store:"source_id"` // member volumes: the managed volume they belong to
	// ArrayID: for a managed volume, the action whose array holds its data
	// now. For a member, the action that built its array.
	ArrayID string `store:"array_id"`
	// Members: for a managed volume, how many members its array has.
	Members int `store:"members"`

	Status   Status    `store:"status"`
	Progress int       `store:"progress"`
	ActionID string    `store:"action_id"`
	ActionAt time.Time `store:"action_at"`

	// LastUtilizationAt and UsedGiB are written once a minute by the
	// utilization collector for each volume an agent reports on. UsedGiB is
	// how much of the volume (for a managed volume, of its array) holds
	// data.
	LastUtilizationAt time.Time `store:"last_utilization_at"`
	UsedGiB           int       `store:"used_gib"`

	CreatedAt time.Time `store:"created_at"`
	UpdatedAt time.Time `store:"updated_at"`
	Rev       int64     `store:"rev"`
}

// Connection is an agent's open connection, keyed by (Account, Instance).
type Connection struct {
	Account      string    `store:"account"`
	Instance     string    `store:"id"`
	ConnectionID string    `store:"connection_id"`
	ConnectedAt  time.Time `store:"connected_at"`
	UpdatedAt    time.Time `store:"updated_at"`
	Rev          int64     `store:"rev"`
}

// AccountConfig is an account's settings, keyed by (Account, Account).
type AccountConfig struct {
	Account      string `store:"account"`
	ID           string `store:"id"`
	AutoOptimize bool   `store:"auto_optimize"`
	MinSizeGiB   int    `store:"min_size_gib"`
	MaxPerRun    int    `store:"max_per_run"`
}

// Job asks a scheduled service to run for one account.
type Job struct {
	Account     string    `json:"account"`
	ScheduledAt time.Time `json:"scheduled_at"`
}

// Action kinds.
const (
	// KindOptimize replaces a monitored volume with an array.
	KindOptimize = "optimize"
	// KindResize replaces a managed volume's array with a new one.
	KindResize = "resize"
)

// ActionRequest asks the dispatcher to start an action on a volume. The
// size and performance are the array's to build.
type ActionRequest struct {
	ActionID    string    `json:"action_id"`
	Account     string    `json:"account"`
	VolumeID    string    `json:"volume_id"`
	Kind        string    `json:"kind"`
	SizeGiB     int       `json:"size_gib"`
	IOPS        int       `json:"iops"`
	Throughput  int       `json:"throughput"`
	RequestedAt time.Time `json:"requested_at"`
	Attempt     int       `json:"attempt"`
}

// Command is what the dispatcher posts to an agent: the agent builds the
// array it describes, splitting the size and performance between the
// members. Its format is the agent's: do not change it.
type Command struct {
	ActionID   string `json:"action_id"`
	Kind       string `json:"kind"`
	VolumeID   string `json:"volume_id"`
	SizeGiB    int    `json:"size_gib"`
	IOPS       int    `json:"iops"`
	Throughput int    `json:"throughput"`
}

// Report states. The format is the agent's: do not change it.
const (
	ReportRunning   = "running"
	ReportSucceeded = "succeeded"
	ReportFailed    = "failed"
	ReportPending   = "pending"  // the instance is busy with another action: ask again later
	ReportRejected  = "rejected" // the volume already has another action
)

// Report is an agent's report about an action. At is the agent's clock.
// Members are the volumes of the array the action builds, from the first
// report on. A succeeded report also gives the array's size and
// performance. Once the agent has switched to the new array, it deletes the
// old one's members.
type Report struct {
	Account      string    `json:"account"`
	Instance     string    `json:"instance"`
	ConnectionID string    `json:"connection_id"`
	ActionID     string    `json:"action_id"`
	VolumeID     string    `json:"volume_id"`
	State        string    `json:"state"`
	Progress     int       `json:"progress"`
	At           time.Time `json:"at"`
	Members      []string  `json:"members,omitempty"`
	SizeGiB      int       `json:"size_gib,omitempty"`
	IOPS         int       `json:"iops,omitempty"`
	Throughput   int       `json:"throughput,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}

// Refresh asks discovery to refresh one managed volume's array: its
// members' records and the volume's totals. The status writer sends one
// when an action succeeds, so a new array's members have complete records
// within a minute rather than at discovery's next run.
type Refresh struct {
	Account     string    `json:"account"`
	VolumeID    string    `json:"volume_id"`
	Region      string    `json:"region"`
	RequestedAt time.Time `json:"requested_at"`
}

// ConnectionEvent is an agent connecting or disconnecting. At is the
// agent's clock.
type ConnectionEvent struct {
	Kind         string    `json:"kind"` // "connect" or "disconnect"
	Account      string    `json:"account"`
	Instance     string    `json:"instance"`
	ConnectionID string    `json:"connection_id"`
	At           time.Time `json:"at"`
}
