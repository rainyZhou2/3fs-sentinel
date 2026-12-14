package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/retention"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

func pinned(ctx context.Context, c client.Reader, namespace string) (map[string]struct{}, error) {
	pins := map[string]struct{}{}
	for _, list := range []client.ObjectList{&v1alpha1.StorageClusterList{}, &v1alpha1.StorageMaintenancePlanList{}} {
		token := ""
		for page := 0; ; page++ {
			if page >= 1000 {
				return nil, fmt.Errorf("pin lookup page budget exceeded")
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			list.SetContinue("")
			if err := c.List(ctx, list, client.InNamespace(namespace), client.Limit(250), client.Continue(token)); err != nil {
				return nil, err
			}
			switch v := list.(type) {
			case *v1alpha1.StorageClusterList:
				if len(v.Items) > 250 {
					return nil, errors.New("cluster page exceeds pin lookup budget")
				}
				for _, cl := range v.Items {
					pins[cl.Status.LatestSnapshotHash] = struct{}{}
				}
				v.Items = nil
			case *v1alpha1.StorageMaintenancePlanList:
				if len(v.Items) > 250 {
					return nil, errors.New("plan page exceeds pin lookup budget")
				}
				for _, p := range v.Items {
					pins[p.Spec.Snapshot.Hash] = struct{}{}
					pins[p.Status.AnalysisArtifactHash] = struct{}{}
					pins[p.Spec.Approval.ReviewedAnalysisHash] = struct{}{}
					pins[p.Status.Approval.SnapshotHash] = struct{}{}
					pins[p.Status.Approval.AnalysisHash] = struct{}{}
				}
				v.Items = nil
			}
			if next := list.GetContinue(); next != "" && next == token {
				return nil, errors.New("retention reference pagination stalled")
			}
			token = list.GetContinue()
			if token == "" {
				break
			}
		}
	}
	delete(pins, "")
	return pins, nil
}

type retentionWorker struct {
	reader             client.Reader
	store              artifact.Store
	namespace, pinFile string
	ttl                time.Duration
	metrics            *retentionMetrics
}

func (w retentionWorker) references(ctx context.Context) (map[string]struct{}, error) {
	pins, err := pinned(ctx, w.reader, w.namespace)
	if err != nil {
		return nil, err
	}
	if w.pinFile != "" {
		extra, err := artifact.ReadPins(w.pinFile)
		if err != nil {
			return nil, err
		}
		maps.Copy(pins, extra)
	}
	return pins, ctx.Err()
}

func (w retentionWorker) sweep(ctx context.Context, now time.Time, prune bool) (inventory artifact.Inventory, removed int, err error) {
	start := time.Now()
	op, cancel := context.WithTimeout(ctx, retention.SweepTimeout)
	defer cancel()
	stage := "references"
	defer func() {
		elapsed := time.Since(start)
		w.metrics.duration.Set(elapsed.Seconds())
		w.metrics.removed.Add(float64(removed))
		logger := ctrl.LoggerFrom(ctx)
		if err != nil {
			w.metrics.success.Set(0)
			w.metrics.failures.WithLabelValues(stage).Inc()
			logger.Error(err, "artifact retention interrupted", "stage", stage, "removed", removed, "duration", elapsed)
			return
		}
		w.metrics.record(inventory, now)
		logger.Info("artifact retention", "pruning", prune && w.ttl > 0, "removed", removed, "protectedObjects", inventory.ProtectedObjects, "protectedBytes", inventory.ProtectedBytes, "expiredObjects", inventory.ExpiredObjects, "duration", elapsed)
	}()
	pins, err := w.references(op)
	if err != nil {
		return inventory, 0, err
	}
	before := time.Time{}
	if w.ttl > 0 {
		before = now.Add(-w.ttl)
	}
	stage = "inventory"
	inventory, err = w.store.Inventory(op, before, pins)
	if err != nil || !prune || w.ttl == 0 || inventory.ExpiredObjects == 0 {
		return inventory, 0, err
	}
	// The scan can span several API pages and in-flight reconciliations.
	// Abandon the entire deletion pass if references changed in either direction.
	stage = "recheck"
	current, err := w.references(op)
	if err != nil {
		return inventory, 0, err
	}
	if !maps.Equal(pins, current) {
		return inventory, 0, errors.New("artifact references changed during inventory")
	}
	stage = "prune"
	removed, err = w.store.Prune(op, before, current, 1000)
	if err != nil {
		return inventory, removed, err
	}
	if removed > 0 {
		stage = "inventory"
		inventory, err = w.store.Inventory(op, before, current)
	}
	return inventory, removed, err
}

func (w retentionWorker) volume(ctx context.Context) {
	now := time.Now()
	v, err := w.store.Volume()
	if err != nil {
		w.metrics.volumeOK.Set(0)
		ctrl.LoggerFrom(ctx).Error(err, "artifact capacity unavailable", "duration", time.Since(now))
		return
	}
	w.metrics.total.Set(float64(v.TotalBytes))
	w.metrics.available.Set(float64(v.AvailableBytes))
	w.metrics.readOnly.Set(0)
	if v.ReadOnly {
		w.metrics.readOnly.Set(1)
	}
	w.metrics.volumeOK.Set(1)
	w.metrics.volumeAt.SetToCurrentTime()
	if v.ReadOnly || v.AvailableBytes <= v.TotalBytes/10 {
		ctrl.LoggerFrom(ctx).Info("artifact volume constrained", "readOnly", v.ReadOnly, "availableBytes", v.AvailableBytes, "totalBytes", v.TotalBytes, "duration", time.Since(now))
	}
}

func (w retentionWorker) runnable() manager.RunnableFunc {
	return func(ctx context.Context) error {
		vol := time.NewTicker(time.Minute)
		sweep := time.NewTicker(retention.Period)
		defer vol.Stop()
		defer sweep.Stop()
		w.volume(ctx)
		w.sweep(ctx, time.Now(), false)
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-vol.C:
				w.volume(ctx)
			case <-sweep.C:
				w.sweep(ctx, time.Now(), true)
			}
		}
	}
}
