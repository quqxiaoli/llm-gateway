package domain

type NodeStatus struct {
	NodeID    string
	QueueSize int
	Healthy   bool
}
