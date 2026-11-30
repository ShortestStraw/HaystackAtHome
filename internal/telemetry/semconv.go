package telemetry

import "go.opentelemetry.io/otel/attribute"

// HaystackAtHome semantic conventions: attribute keys of custom metrics.
// This is the code side of SEMCONV.md, keep them in sync.
const (
	// photo API (gateway)
	AttrPhotoOperation    = attribute.Key("haystack.photo.operation")     // upload | download | delete | list
	AttrPhotoOutcome      = attribute.Key("haystack.photo.outcome")       // success | not_found | unauthorized | invalid | unavailable | error
	AttrAuthFailureReason = attribute.Key("haystack.auth.failure.reason") // missing_credentials | signature_mismatch | clock_skew

	// storage service
	AttrVolumeID          = attribute.Key("haystack.volume.id")           // decimal volume key, unique within a storage node
	AttrVolumeIOOperation = attribute.Key("haystack.volume.io.operation") // read | write | delete | sync
	AttrVolumeState       = attribute.Key("haystack.volume.state")        // used | free
	AttrObjectState       = attribute.Key("haystack.object.state")        // live | deleted
	AttrCompactionOutcome = attribute.Key("haystack.compaction.outcome")  // success | failure
)
