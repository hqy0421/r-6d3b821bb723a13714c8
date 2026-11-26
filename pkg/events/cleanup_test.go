package events

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/powerhome/pac-quota-controller/pkg/metrics"
)

func newCleanupTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = eventsv1.AddToScheme(s)
	return s
}

// makePACEvent builds an event as the controller records it: regarding the CRQ,
// with no PAC labels (the events.k8s.io recorder does not set any). The CRQ
// reference carries a UID, as reference.GetReference populates it from the
// object's metadata — every event recorded against one quota incarnation shares
// it.
func makePACEvent(name, crq string, at time.Time) *eventsv1.Event {
	return makePACEventWithUID(name, crq, "uid-"+crq, at)
}

// makePACEventWithUID builds an event for a specific quota incarnation; pass an
// empty uid for stored events that predate UID tagging.
func makePACEventWithUID(name, crq, uid string, at time.Time) *eventsv1.Event {
	return &eventsv1.Event{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Regarding:  corev1.ObjectReference{Kind: crqEventKind, Name: crq, UID: types.UID(uid)},
		EventTime:  metav1.MicroTime{Time: at},
		Reason:     "QuotaExceeded",
		Type:       "Warning",
		Note:       "test event",
	}
}

var _ = Describe("EventCleanupManager.cleanup", func() {
	var (
		ctx    context.Context
		logger *zap.Logger
	)

	BeforeEach(func() {
		ctx = context.Background()
		logger = zap.NewNop()
	})

	assertGone := func(fc client.Client, name string) {
		err := fc.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &eventsv1.Event{})
		Expect(client.IgnoreNotFound(err)).To(Succeed())
		Expect(err).To(HaveOccurred(), "expected %s to be deleted", name)
	}
	assertExists := func(fc client.Client, name string) {
		Expect(fc.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &eventsv1.Event{})).
			To(Succeed(), "expected %s to be kept", name)
	}

	It("deletes expired CRQ events and counts them, keeping fresh ones", func() {
		old := time.Now().Add(-48 * time.Hour) // older than MaxAge

		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEvent("evt-old-1", "quota-a", old),
				makePACEvent("evt-old-2", "quota-a", old),
				makePACEvent("evt-fresh", "quota-a", time.Now()),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour,
			MaxEventsPerCRQ: 100,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		pre := promtestutil.ToFloat64(metrics.EventsCleanedTotal)
		Expect(mgr.cleanup(ctx)).To(Succeed())

		assertGone(fc, "evt-old-1")
		assertGone(fc, "evt-old-2")
		assertExists(fc, "evt-fresh")
		Expect(promtestutil.ToFloat64(metrics.EventsCleanedTotal) - pre).
			To(Equal(float64(2)))
	})

	It("trims to MaxEventsPerCRQ, keeping the newest events", func() {
		now := time.Now()

		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEvent("evt-oldest", "quota-b", now.Add(-3*time.Hour)),
				makePACEvent("evt-middle", "quota-b", now.Add(-2*time.Hour)),
				makePACEvent("evt-newest", "quota-b", now.Add(-1*time.Hour)),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour, // none are expired by age
			MaxEventsPerCRQ: 2,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		Expect(mgr.cleanup(ctx)).To(Succeed())

		assertGone(fc, "evt-oldest")
		assertExists(fc, "evt-middle")
		assertExists(fc, "evt-newest")
	})

	It("groups by CRQ so one CRQ's trim does not affect another", func() {
		now := time.Now()

		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEvent("a-1", "quota-a", now.Add(-2*time.Hour)),
				makePACEvent("a-2", "quota-a", now.Add(-1*time.Hour)),
				makePACEvent("b-1", "quota-b", now.Add(-1*time.Hour)),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour,
			MaxEventsPerCRQ: 1,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		Expect(mgr.cleanup(ctx)).To(Succeed())

		assertGone(fc, "a-1") // quota-a trimmed to its newest
		assertExists(fc, "a-2")
		assertExists(fc, "b-1") // quota-b untouched (only one event)
	})

	It("gives a recreated quota its own budget under the same name", func() {
		now := time.Now()

		// quota-reused was deleted and recreated: the old incarnation's events
		// are still around under a different UID. The new incarnation must get
		// its full budget rather than competing with the old events by name.
		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEventWithUID("old-1", "quota-reused", "uid-old", now.Add(-2*time.Hour)),
				makePACEventWithUID("old-2", "quota-reused", "uid-old", now.Add(-1*time.Hour)),
				makePACEventWithUID("new-1", "quota-reused", "uid-new", now.Add(-time.Minute)),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour, // nothing expires by age
			MaxEventsPerCRQ: 1,              // one event per incarnation
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		Expect(mgr.cleanup(ctx)).To(Succeed())

		// The old incarnation is trimmed to its newest event; the new
		// incarnation keeps its own single event.
		assertGone(fc, "old-1")
		assertExists(fc, "old-2")
		assertExists(fc, "new-1")
	})

	It("ages out events with a missing UID without spending the new instance's budget", func() {
		now := time.Now()

		// Legacy events carry no UID. They are only subject to ageing, and must
		// not count toward — or displace — a live incarnation's cap.
		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEventWithUID("legacy-1", "quota-legacy", "", now.Add(-30*time.Hour)),
				makePACEventWithUID("legacy-2", "quota-legacy", "", now.Add(-time.Hour)),
				makePACEventWithUID("legacy-3", "quota-legacy", "", now.Add(-time.Minute)),
				makePACEventWithUID("live-1", "quota-legacy", "uid-live", now.Add(-2*time.Hour)),
				makePACEventWithUID("live-2", "quota-legacy", "uid-live", now.Add(-time.Hour)),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour,
			MaxEventsPerCRQ: 2,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		Expect(mgr.cleanup(ctx)).To(Succeed())

		// The stale legacy event is aged out...
		assertGone(fc, "legacy-1")
		// ...but its fresh siblings are not trimmed by the count cap, so they
		// cannot eat into the live incarnation's budget.
		assertExists(fc, "legacy-2")
		assertExists(fc, "legacy-3")
		assertExists(fc, "live-1")
		assertExists(fc, "live-2")
	})

	It("breaks ties on the observation time deterministically", func() {
		at := time.Now().Add(-time.Hour) // identical timestamps

		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(
				makePACEventWithUID("tie-b", "quota-tie", "uid-tie", at),
				makePACEventWithUID("tie-a", "quota-tie", "uid-tie", at),
				makePACEventWithUID("tie-c", "quota-tie", "uid-tie", at),
			).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour,
			MaxEventsPerCRQ: 2,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		Expect(mgr.cleanup(ctx)).To(Succeed())

		// Name order decides the survivor set, so repeated runs converge on the
		// same result: the lexicographically last event is the one dropped.
		assertGone(fc, "tie-c")
		assertExists(fc, "tie-a")
		assertExists(fc, "tie-b")
	})

	It("skips and does not count events refreshed after the list", func() {
		old := time.Now().Add(-48 * time.Hour)

		refreshed := makePACEvent("evt-refreshed", "quota-skip", old)
		plain := makePACEvent("evt-plain", "quota-skip", old)

		// Simulate another writer refreshing the event — e.g. its series
		// advancing — between our list and our delete.
		fc := clientfake.NewClientBuilder().
			WithScheme(newCleanupTestScheme()).
			WithObjects(refreshed, plain).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object,
					opts ...client.DeleteOption) error {
					if obj.GetName() != "evt-refreshed" {
						return c.Delete(ctx, obj, opts...)
					}
					var current eventsv1.Event
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), &current); err != nil {
						return err
					}
					current.Note = "refreshed by another writer"
					current.Series = &eventsv1.EventSeries{
						Count:            2,
						LastObservedTime: metav1.MicroTime{Time: time.Now()},
					}
					if err := c.Update(ctx, &current); err != nil {
						return err
					}
					return c.Delete(ctx, obj, opts...)
				},
			}).
			Build()

		mgr := NewEventCleanupManager(fc, CleanupConfig{
			MaxAge:          24 * time.Hour,
			MaxEventsPerCRQ: 100,
			CleanupInterval: time.Hour,
			Enabled:         true,
		}, logger)

		pre := promtestutil.ToFloat64(metrics.EventsCleanedTotal)
		Expect(mgr.cleanup(ctx)).To(Succeed())

		// The refreshed record survives, and the counter only reflects the one
		// event that was actually removed.
		assertExists(fc, "evt-refreshed")
		assertGone(fc, "evt-plain")
		Expect(promtestutil.ToFloat64(metrics.EventsCleanedTotal) - pre).
			To(Equal(float64(1)))
	})
})
