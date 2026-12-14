package main

import (
	"context"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"time"
)

func pinned(ctx context.Context, c client.Reader, namespace string) (map[string]struct{}, error) {
	pins := map[string]struct{}{}
	for _, list := range []client.ObjectList{&v1alpha1.StorageClusterList{}, &v1alpha1.StorageMaintenancePlanList{}} {
		token := ""
		for page := 0; ; page++ {
			if page >= 1000 {
				return nil, fmt.Errorf("pin lookup page budget exceeded")
			}
			if err := c.List(ctx, list, client.InNamespace(namespace), client.Limit(250), client.Continue(token)); err != nil {
				return nil, err
			}
			switch v := list.(type) {
			case *v1alpha1.StorageClusterList:
				for _, cl := range v.Items {
					pins[cl.Status.LatestSnapshotHash] = struct{}{}
				}
			case *v1alpha1.StorageMaintenancePlanList:
				for _, p := range v.Items {
					pins[p.Spec.Snapshot.Hash] = struct{}{}
					pins[p.Status.AnalysisArtifactHash] = struct{}{}
				}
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

func retentionWorker(c client.Reader, store artifact.Store, ns string, ttl time.Duration) manager.RunnableFunc {
	return func(ctx context.Context) error {
		ticker := time.NewTicker(min(15*time.Minute, ttl/4))
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case now := <-ticker.C:
				op, cancel := context.WithTimeout(ctx, time.Minute)
				pins, err := pinned(op, c, ns)
				removed := 0
				if err == nil {
					removed, err = store.Prune(op, now.Add(-ttl), pins, 1000)
				}
				cancel()
				if err != nil {
					ctrl.LoggerFrom(ctx).Error(err, "artifact retention interrupted", "removed", removed)
				} else {
					ctrl.LoggerFrom(ctx).Info("artifact retention", "removed", removed, "references", len(pins))
				}
			}
		}
	}
}
