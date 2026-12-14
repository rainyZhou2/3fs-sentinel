package model

import "errors"

// The zero value preserves an absent field when replaying older artifacts.
// Explicit null also means unknown, but survives an ingest and export cycle.
type SLOObservation uint8

const (
	SLOMissing SLOObservation = iota
	SLONull
	SLONotBreached
	SLOBreached
)

func ObservedSLO(breached bool) SLOObservation {
	if breached {
		return SLOBreached
	}
	return SLONotBreached
}

func (s *SLOObservation) UnmarshalJSON(raw []byte) error {
	switch string(raw) {
	case "null":
		*s = SLONull
	case "true":
		*s = SLOBreached
	case "false":
		*s = SLONotBreached
	default:
		return errors.New("sloBreached must be boolean or null")
	}
	return nil
}

func (s SLOObservation) MarshalJSON() ([]byte, error) {
	switch s {
	case SLOMissing, SLONull:
		return []byte("null"), nil
	case SLOBreached:
		return []byte("true"), nil
	case SLONotBreached:
		return []byte("false"), nil
	default:
		return nil, errors.New("invalid SLO observation")
	}
}
