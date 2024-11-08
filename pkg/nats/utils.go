package nats

import (
	"encoding/json"

	"github.com/nats-io/nats.go"
)

// RetentionPolicy - convert human readble setting to nats.RetentionPolicy
func RetentionPolicy(name string) nats.RetentionPolicy {

	policy := nats.LimitsPolicy
	switch name {
	case "limits":
		policy = nats.LimitsPolicy
	case "interest":
		policy = nats.InterestPolicy
	case "work":
		policy = nats.WorkQueuePolicy
	default:
		policy = nats.LimitsPolicy

	}

	return policy
}

// DiscardPolicy - convert human readble setting to nats.DiscardPolicy
func DiscardPolicy(name string) nats.DiscardPolicy {

	policy := nats.DiscardOld
	switch name {
	case "old":
		policy = nats.DiscardOld
	case "new":
		policy = nats.DiscardNew
	default:
		policy = nats.DiscardOld

	}

	return policy
}

// StorageType - convert human readble setting to nats.StorageType
func StorageType(name string) nats.StorageType {

	stType := nats.MemoryStorage
	switch name {
	case "memory":
		stType = nats.MemoryStorage
	case "file":
		stType = nats.FileStorage
	default:
		stType = nats.MemoryStorage

	}

	return stType
}

// DeliverPolicy - convert human readble setting to nats.DeliverPolicy
func DeliverPolicy(name string) nats.DeliverPolicy {

	policy := nats.DeliverAllPolicy
	switch name {
	case "all":
		policy = nats.DeliverAllPolicy
	case "new":
		policy = nats.DeliverNewPolicy
	case "subject":
		policy = nats.DeliverLastPerSubjectPolicy
	case "last":
		policy = nats.DeliverLastPolicy
	case "1h":
		policy = nats.DeliverByStartTimePolicy
	case "msg_sequence":
		policy = nats.DeliverByStartSequencePolicy
	default:
		policy = nats.DeliverAllPolicy

	}

	return policy
}

// AckPolicy - convert human readble setting to nats.AckPolicy
func AckPolicy(name string) nats.AckPolicy {

	policy := nats.AckAllPolicy
	switch name {
	case "all":
		policy = nats.AckAllPolicy
	case "none":
		policy = nats.AckNonePolicy
	case "explicit":
		policy = nats.AckExplicitPolicy
	default:
		policy = nats.AckAllPolicy

	}

	return policy
}

// ReplayPolicy - convert human readble setting to nats.ReplayPolicy
func ReplayPolicy(name string) nats.ReplayPolicy {

	policy := nats.ReplayInstantPolicy
	switch name {
	case "original":
		policy = nats.ReplayOriginalPolicy
	case "instant":
		policy = nats.ReplayInstantPolicy
	default:
		policy = nats.ReplayInstantPolicy

	}

	return policy
}

// Pretty print JSON structures through json.MarshalIndent
func PrettyStruct(data interface{}) (string, error) {
	val, err := json.MarshalIndent(data, "", "    ")
	if err != nil {
		return "", err
	}
	return string(val), nil
}
