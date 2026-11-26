package events

import (
	"context"
	"sort"
	"time"

	"go.uber.org/zap"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/powerhome/pac-quota-controller/pkg/metrics"
)

// eventTime returns the most recent observation time for an Event, falling
// back through Series.LastObservedTime, EventTime, and the deprecated
// LastTimestamp/FirstTimestamp fields for events translated from core/v1.
func eventTime(e *eventsv1.Event) time.Time {
	if e.Series != nil && !e.Series.LastObservedTime.IsZero() {
		return e.Series.LastObservedTime.Time
	}
	if !e.EventTime.IsZero() {
		return e.EventTime.Time
	}
	if !e.DeprecatedLastTimestamp.IsZero() {
		return e.DeprecatedLastTimestamp.Time
	}
	return e.DeprecatedFirstTimestamp.Time
}

const (
	// crqEventKind is the Regarding kind on every event the controller records.
	crqEventKind = "ClusterResourceQuota"
)

// CleanupConfig holds configuration for event cleanup
type CleanupConfig struct {
	// MaxAge is the maximum age for events before cleanup
	MaxAge time.Duration
	// MaxEventsPerCRQ is the maximum number of events to keep per live quota
	// incarnation (one CRQ name+UID). A quota deleted and recreated under the
	// same name is a new incarnation with its own budget; stored events that
	// carry no UID get no count budget and are only removed by MaxAge.
	MaxEventsPerCRQ int
	// CleanupInterval is how often to run cleanup
	CleanupInterval time.Duration
	// Enabled controls whether cleanup is active
	Enabled bool
}

// DefaultCleanupConfig returns default cleanup configuration
func DefaultCleanupConfig() CleanupConfig {
	return CleanupConfig{
		MaxAge:          24 * time.Hour, // Keep events for 24 hours
		MaxEventsPerCRQ: 100,            // Keep max 100 events per CRQ
		CleanupInterval: 1 * time.Hour,  // Run cleanup every hour
		Enabled:         true,
	}
}

// EventCleanupManager manages automatic cleanup of PAC quota events
type EventCleanupManager struct {
	client client.Client
	config CleanupConfig
	logger *zap.Logger
}

// NewEventCleanupManager creates a new cleanup manager
func NewEventCleanupManager(k8sClient client.Client, config CleanupConfig, logger *zap.Logger) *EventCleanupManager {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &EventCleanupManager{
		client: k8sClient,
		config: config,
		logger: logger.Named("event-cleanup"),
	}
}

// Start begins the cleanup process
func (m *EventCleanupManager) Start(ctx context.Context) {
	if !m.config.Enabled {
		m.logger.Info("Event cleanup disabled")
		return
	}

	m.logger.Info("Starting event cleanup manager",
		zap.Duration("interval", m.config.CleanupInterval),
		zap.Duration("max_age", m.config.MaxAge),
		zap.Int("max_events_per_crq", m.config.MaxEventsPerCRQ))

	ticker := time.NewTicker(m.config.CleanupInterval)
	defer ticker.Stop()

	// Run initial cleanup
	if err := m.cleanup(ctx); err != nil {
		m.logger.Error("Failed initial event cleanup", zap.Error(err))
	}

	for {
		select {
		case <-ctx.Done():
			m.logger.Info("Event cleanup manager stopping")
			return
		case <-ticker.C:
			if err := m.cleanup(ctx); err != nil {
				m.logger.Error("Failed to cleanup events", zap.Error(err))
			}
		}
	}
}

// crqInstance identifies one incarnation of a ClusterResourceQuota. Events
// recorded against the same name but a different UID belong to different
// quotas: deleting a quota and recreating it under the same name starts a
// fresh object with a fresh UID. Each incarnation therefore keeps its own
// retention budget, so events from the old quota cannot crowd out the new
// one's. An empty UID marks events that predate UID tagging (or were
// translated from core/v1); they cannot be attributed to any incarnation.
type crqInstance struct {
	name string
	uid  string
}

// instanceForEvent returns the quota incarnation an event belongs to.
func instanceForEvent(e *eventsv1.Event) crqInstance {
	return crqInstance{name: e.Regarding.Name, uid: string(e.Regarding.UID)}
}

// cleanup performs the actual event cleanup
func (m *EventCleanupManager) cleanup(ctx context.Context) error {
	allEvents, err := m.getPACEvents(ctx)
	if err != nil {
		return err
	}

	if len(allEvents) == 0 {
		m.logger.Debug("No PAC quota events found for cleanup")
		return nil
	}

	// Group events by the quota incarnation they were recorded against, not
	// just by name: a recreated quota reusing an old name must be kept separate
	// from the events recorded against the deleted object.
	eventsByInstance := make(map[crqInstance][]eventsv1.Event)
	for _, event := range allEvents {
		inst := instanceForEvent(&event)
		eventsByInstance[inst] = append(eventsByInstance[inst], event)
	}

	var deletedCount int
	cutoff := time.Now().Add(-m.config.MaxAge)

	// Process each incarnation's events
	for inst, instEvents := range eventsByInstance {
		deleted := m.cleanupEventsForInstance(ctx, inst, instEvents, cutoff)
		deletedCount += deleted
	}

	if deletedCount > 0 {
		m.logger.Info("Cleaned up old events", zap.Int("count", deletedCount))
	}

	return nil
}

// getPACEvents lists every event the controller recorded against a CRQ.
func (m *EventCleanupManager) getPACEvents(ctx context.Context) ([]eventsv1.Event, error) {
	list := &eventsv1.EventList{}
	if err := m.client.List(ctx, list, client.InNamespace(metav1.NamespaceDefault)); err != nil {
		return nil, err
	}

	pac := make([]eventsv1.Event, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Regarding.Kind == crqEventKind {
			pac = append(pac, list.Items[i])
		}
	}
	return pac, nil
}

// cleanupEventsForInstance cleans up events belonging to a single quota
// incarnation. Events older than the cutoff are deleted first; only then is the
// per-instance count cap applied, so an instance that is over the cap purely
// because of expired events is not trimmed further.
func (m *EventCleanupManager) cleanupEventsForInstance(ctx context.Context, inst crqInstance,
	events []eventsv1.Event, cutoff time.Time) int {

	var toDelete []eventsv1.Event
	var validEvents []eventsv1.Event

	// First pass: remove events whose most recent observation is older than MaxAge.
	for _, event := range events {
		if eventTime(&event).Before(cutoff) {
			toDelete = append(toDelete, event)
		} else {
			validEvents = append(validEvents, event)
		}
	}

	// Second pass: if the instance still has too many events, keep only the most
	// recent. Events with no UID predate instance tagging, so they are only
	// aged out above — they get no count budget of their own and must never
	// consume a live instance's budget.
	if inst.uid != "" && len(validEvents) > m.config.MaxEventsPerCRQ {
		sort.SliceStable(validEvents, func(i, j int) bool {
			ti, tj := eventTime(&validEvents[i]), eventTime(&validEvents[j])
			if !ti.Equal(tj) {
				return ti.After(tj)
			}
			// Identical timestamps are common (events sharing a reconcile).
			// Order by name so the surviving set does not depend on map or
			// list ordering.
			return validEvents[i].Name < validEvents[j].Name
		})

		// Mark excess events for deletion
		excess := validEvents[m.config.MaxEventsPerCRQ:]
		toDelete = append(toDelete, excess...)
	}

	// Delete the events. Each delete carries the resourceVersion observed at
	// list time: if the event was refreshed (its series advanced) or removed by
	// another cleanup pass in the meantime, the delete is skipped instead of
	// destroying the newer record.
	deletedCount := 0
	for i := range toDelete {
		event := toDelete[i]
		var opts []client.DeleteOption
		if event.ResourceVersion != "" {
			rv := event.ResourceVersion
			opts = append(opts, client.Preconditions{ResourceVersion: &rv})
		}

		if err := m.client.Delete(ctx, &event, opts...); err != nil {
			switch {
			case apierrors.IsNotFound(err):
				// Already removed by a concurrent cleanup pass; not our deletion.
				m.logger.Debug("Event already deleted, skipping",
					zap.String("event", event.Name),
					zap.String("crq_name", inst.name),
					zap.String("crq_uid", inst.uid))
			case apierrors.IsConflict(err):
				// Refreshed since we listed it — leave the newer record alone.
				m.logger.Debug("Event changed since listing, skipping delete",
					zap.String("event", event.Name),
					zap.String("crq_name", inst.name),
					zap.String("crq_uid", inst.uid))
			default:
				m.logger.Error("Failed to delete event",
					zap.Error(err),
					zap.String("event", event.Name),
					zap.String("crq_name", inst.name),
					zap.String("crq_uid", inst.uid),
					zap.String("reason", event.Reason))
			}
			continue
		}

		deletedCount++
		metrics.EventsCleanedTotal.Inc()
		m.logger.Debug("Deleted old event",
			zap.String("event", event.Name),
			zap.String("crq_name", inst.name),
			zap.String("crq_uid", inst.uid),
			zap.String("reason", event.Reason),
			zap.Duration("age", time.Since(eventTime(&event))))
	}

	if deletedCount > 0 {
		m.logger.Debug("Cleaned up events for CRQ",
			zap.String("crq_name", inst.name),
			zap.String("crq_uid", inst.uid),
			zap.Int("deleted_count", deletedCount),
			zap.Int("remaining_count", len(events)-deletedCount))
	}

	return deletedCount
}

// GetCleanupStats returns statistics about the cleanup operation (for testing/monitoring)
func (m *EventCleanupManager) GetCleanupStats(ctx context.Context) (map[string]int, error) {
	allEvents, err := m.getPACEvents(ctx)
	if err != nil {
		return nil, err
	}

	crqCounts := make(map[string]int)
	for _, event := range allEvents {
		crqCounts[event.Regarding.Name]++
	}

	return map[string]int{
		"total_events":     len(allEvents),
		"crqs_with_events": len(crqCounts),
	}, nil
}
