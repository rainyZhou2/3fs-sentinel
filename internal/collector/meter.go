package collector

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"golang.org/x/sys/unix"
)

const maxMeterFile = 8 << 20

type meterConfig struct {
	Directory      string `json:"sourceDirectory"`
	Window         int    `json:"windowSeconds"`
	Alignment      int    `json:"alignmentSeconds"`
	MaxCapacityAge int    `json:"maxCapacityAgeSeconds"`
}

func (c meterConfig) validate() error {
	if !absolute(c.Directory) || c.Directory == "/" || !validMeasurementLimits(c.Window, c.Alignment, c.MaxCapacityAge) {
		return errors.New("invalid meter source, window or capacity lifetime")
	}
	return nil
}

type meter struct {
	cfg     meterConfig
	cluster string
	age     time.Duration
	history progressHistory
}

type meterIdentity struct {
	Version  string    `json:"version"`
	Cluster  string    `json:"clusterId"`
	Revision string    `json:"scopeRevision"`
	Observed time.Time `json:"observedAt"`
}

type meterSample struct {
	meterIdentity
	Paths   []pathSample   `json:"paths"`
	Targets []targetSample `json:"targets"`
}

type pathSample struct {
	ID         string  `json:"id"`
	Epoch      string  `json:"epoch"`
	Production *uint64 `json:"productionBytes"`
}

type targetSample struct {
	ID              string  `json:"id"`
	Epoch           string  `json:"epoch"`
	Read            *uint64 `json:"readBytes,omitempty"`
	Write           *uint64 `json:"writeBytes,omitempty"`
	BackgroundRead  *uint64 `json:"backgroundReadBytes"`
	BackgroundWrite *uint64 `json:"backgroundWriteBytes"`
}

type meterBudget struct {
	meterIdentity
	Pin      string               `json:"topologyFingerprint,omitempty"`
	Progress []telemetry.Progress `json:"recoveryProgress"`
	Paths    []pathCapacity       `json:"paths"`
	Targets  []targetCapacity     `json:"targets"`
}

func readMeterFile(ctx context.Context, dir *os.File, at time.Time, suffix string, dst any) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	name := strconv.FormatInt(at.Unix(), 10) + suffix
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("open meter sample %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { err = errors.Join(err, f.Close()) }()
	before, err := f.Stat()
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() || before.Mode().Perm()&0022 != 0 || before.Size() <= 0 || before.Size() > maxMeterFile {
		return errors.New("unsafe meter sample permissions, type or size")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxMeterFile+1))
	if err != nil {
		return err
	}
	after, err := f.Stat()
	if err != nil {
		return err
	}
	if int64(len(raw)) != before.Size() || after.Size() != before.Size() || !before.ModTime().Equal(after.ModTime()) || before.Mode() != after.Mode() {
		return errors.New("meter sample changed while reading")
	}
	if err := decode(raw, dst); err != nil {
		return fmt.Errorf("invalid meter sample %s: %w", name, err)
	}
	return ctx.Err()
}

// Read immutable, timestamp-addressed boundary samples. A restart does not
// lose the beginning of a window or permit a poll timestamp to replace it.
func (m *meter) collect(ctx context.Context, now time.Time) (out publication, err error) {
	if err := ctx.Err(); err != nil {
		return publication{}, err
	}
	dir, err := openInput(m.cfg.Directory, unix.O_DIRECTORY)
	if err != nil {
		return publication{}, fmt.Errorf("open meter directory: %w", err)
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	info, err := dir.Stat()
	if err != nil {
		return publication{}, err
	}
	if info.Mode().Perm()&0022 != 0 {
		return publication{}, errors.New("unsafe meter directory permissions")
	}
	alignment := int64(m.cfg.Alignment)
	end := time.Unix(now.Unix()-now.Unix()%alignment, 0).UTC()
	start := end.Add(-time.Duration(m.cfg.Window) * time.Second)
	var a, b meterSample
	var budgets meterBudget
	if err := readMeterFile(ctx, dir, start, ".json", &a); err != nil {
		return publication{}, err
	}
	if err := readMeterFile(ctx, dir, end, ".json", &b); err != nil {
		return publication{}, err
	}
	if err := readMeterFile(ctx, dir, end, ".budget.json", &budgets); err != nil {
		return publication{}, err
	}
	if !a.Observed.Equal(start) || !b.Observed.Equal(end) || !budgets.Observed.Equal(end) ||
		a.Cluster != m.cluster || b.Cluster != m.cluster || budgets.Cluster != m.cluster ||
		a.Version != "meter-v1" || b.Version != "meter-v1" || budgets.Version != "meter-budget-v1" ||
		!identifier.MatchString(a.Revision) || a.Revision != b.Revision || a.Revision != budgets.Revision ||
		budgets.Pin != "" && !model.ValidTopologyFingerprint(budgets.Pin) {
		return publication{}, errors.New("invalid meter identity, window or scope revision")
	}
	r, err := pairSamples(a, b, budgets)
	if err != nil {
		return publication{}, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return publication{}, err
	}
	if len(data) > maxMeterFile {
		return publication{}, errors.New("meter output exceeds recovery input limit")
	}
	// Apply the same byte-counter and recovery membership contracts as the consumer.
	limits := recoveryEndpoint{Window: m.cfg.Window, Alignment: m.cfg.Alignment, MaxCapacityAge: m.cfg.MaxCapacityAge}
	observed, err := limits.convert(data, m.cluster, r.Pin, now, m.age)
	if err != nil {
		return publication{}, err
	}
	feed := observed.remote
	report := telemetry.Report{Version: feed.Version, Cluster: m.cluster, Observed: end, Progress: feed.Progress, Budgets: feed.Budgets, Metrics: feed.Metrics}
	_, fragment, err := report.Encode(now)
	if err != nil {
		return publication{}, fmt.Errorf("invalid meter evidence: %w", err)
	}
	if !fragment.Complete {
		return publication{}, errors.New("incomplete meter evidence")
	}
	if err := ctx.Err(); err != nil {
		return publication{}, err
	}
	// The scope revision is local to the source and is not on the v1 wire.
	feed.rawHash, err = model.CanonicalHash([2]string{a.Revision, feed.rawHash})
	if err != nil {
		return publication{}, err
	}
	if err := m.history.accept(*feed); err != nil {
		return publication{}, err
	}
	return publication{data: data, oldest: end, expires: observed.expires, windowEnd: observed.windowEnd, windowUntil: observed.windowUntil}, nil
}

func pairSamples(a, b meterSample, budget meterBudget) (counterReport, error) {
	if a.Paths == nil || b.Paths == nil || budget.Paths == nil || len(a.Paths) > 1024 || len(a.Targets) == 0 || len(a.Targets) > 16384 ||
		len(a.Paths) != len(b.Paths) || len(a.Paths) != len(budget.Paths) || len(a.Targets) != len(b.Targets) || len(a.Targets) != len(budget.Targets) ||
		budget.Progress == nil || len(budget.Progress) > 1024 {
		return counterReport{}, errors.New("invalid or changed meter inventory")
	}
	for _, s := range []*meterSample{&a, &b} {
		slices.SortFunc(s.Paths, func(x, y pathSample) int { return cmp.Compare(x.ID, y.ID) })
		slices.SortFunc(s.Targets, func(x, y targetSample) int { return cmp.Compare(x.ID, y.ID) })
	}
	slices.SortFunc(budget.Paths, func(x, y pathCapacity) int { return cmp.Compare(x.ID, y.ID) })
	slices.SortFunc(budget.Targets, func(x, y targetCapacity) int { return cmp.Compare(x.ID, y.ID) })
	slices.SortFunc(budget.Progress, func(x, y telemetry.Progress) int { return cmp.Compare(x.ID, y.ID) })
	r := counterReport{Version: "v1", Cluster: b.Cluster, Pin: budget.Pin, Start: a.Observed.UTC(), End: b.Observed.UTC(), Observed: b.Observed.UTC(),
		Progress: budget.Progress, Paths: make([]pathCounters, len(a.Paths)), Targets: make([]targetCounters, len(a.Targets))}
	targets := make(map[string]bool, len(a.Targets))
	for i, x := range a.Targets {
		y, c := b.Targets[i], budget.Targets[i]
		if x.ID != y.ID || c.ID != x.ID || targets[x.ID] || (x.Read == nil) != (y.Read == nil) || (x.Write == nil) != (y.Write == nil) || (x.Read == nil) != (x.Write == nil) {
			return counterReport{}, errors.New("changed target identity or counter selection")
		}
		targets[x.ID] = true
		t := targetCounters{targetCapacity: c, BackgroundRead: counterPair{x.BackgroundRead, y.BackgroundRead, x.Epoch, y.Epoch}, BackgroundWrite: counterPair{x.BackgroundWrite, y.BackgroundWrite, x.Epoch, y.Epoch}}
		if x.Read != nil {
			t.Read = &counterPair{x.Read, y.Read, x.Epoch, y.Epoch}
			t.Write = &counterPair{x.Write, y.Write, x.Epoch, y.Epoch}
		}
		r.Targets[i] = t
	}
	for i, x := range a.Paths {
		y, c := b.Paths[i], budget.Paths[i]
		if x.ID != y.ID || c.ID != x.ID || len(c.Targets) < 2 || len(c.Targets) > 4096 {
			return counterReport{}, errors.New("changed path identity or invalid path membership")
		}
		slices.Sort(c.Targets)
		for _, id := range c.Targets {
			if !targets[id] {
				return counterReport{}, errors.New("path member outside meter inventory")
			}
		}
		r.Paths[i] = pathCounters{pathCapacity: c, Production: counterPair{x.Production, y.Production, x.Epoch, y.Epoch}}
	}
	return r, nil
}
