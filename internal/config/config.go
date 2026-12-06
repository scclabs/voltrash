// Package config reads the platform settings the operator needs from the
// platform ConfigMap that workspace renders. Only trashRetention is read; the
// other keys belong to workspace and the project operator, which ignore the keys
// they do not use.
package config

import (
	"context"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	// DefaultConfigMapName is the platform ConfigMap that workspace renders.
	DefaultConfigMapName = "workspace-platform"
	// DefaultTrashRetention is kept when the platform config does not set one.
	DefaultTrashRetention = 7 * 24 * time.Hour
	// DefaultCacheTTL is how long a loaded ConfigMap is cached in memory to
	// avoid redundant API calls and YAML parsing during burst deletions.
	DefaultCacheTTL = 5 * time.Second

	// configKey holds the platform config in the ConfigMap.
	configKey = "config.yaml"
)

// Config is the part of the platform config the operator reads.
type Config struct {
	// TrashRetention is the default retention of deleted volumes.
	TrashRetention metav1.Duration `json:"trashRetention,omitzero"`
}

// Loader reads the platform config with a short-TTL in-memory cache so burst
// volume deletions do not hammer the API server while ConfigMap updates still
// take effect within a few seconds.
type Loader struct {
	Reader    client.Reader
	Namespace string
	Name      string
	// CacheTTL overrides DefaultCacheTTL when > 0; negative disables caching.
	CacheTTL time.Duration
	// Now overrides time.Now when set (for deterministic tests).
	Now func() time.Time

	mu        sync.RWMutex
	cached    *Config
	expiresAt time.Time
}

func (l *Loader) now() time.Time {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now()
}

func (l *Loader) ttl() time.Duration {
	if l.CacheTTL < 0 {
		return 0
	}
	if l.CacheTTL > 0 {
		return l.CacheTTL
	}
	return DefaultCacheTTL
}

// Get returns the platform config, with the default trash retention applied.
func (l *Loader) Get(ctx context.Context) (*Config, error) {
	ttl := l.ttl()
	now := l.now()
	if ttl > 0 {
		l.mu.RLock()
		if l.cached != nil && now.Before(l.expiresAt) {
			c := l.cached
			l.mu.RUnlock()
			return c, nil
		}
		l.mu.RUnlock()

		l.mu.Lock()
		defer l.mu.Unlock()
		// Re-check after acquiring write lock so concurrent callers coalesce.
		now = l.now()
		if l.cached != nil && now.Before(l.expiresAt) {
			return l.cached, nil
		}
	}

	cm := &corev1.ConfigMap{}
	if err := l.Reader.Get(ctx, types.NamespacedName{Namespace: l.Namespace, Name: l.Name}, cm); err != nil {
		return nil, fmt.Errorf("get platform config %s/%s: %w", l.Namespace, l.Name, err)
	}
	c := &Config{}
	if err := yaml.Unmarshal([]byte(cm.Data[configKey]), c); err != nil {
		return nil, fmt.Errorf("parse platform config: %w", err)
	}
	if c.TrashRetention.Duration <= 0 {
		c.TrashRetention.Duration = DefaultTrashRetention
	}
	if ttl > 0 {
		l.cached = c
		l.expiresAt = l.now().Add(ttl)
	}
	return c, nil
}
