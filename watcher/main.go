package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// newKubeClient builds a Kubernetes API clientset.
//
// It first tries the in-cluster config (which is what the pod will use
// once deployed: a ServiceAccount token mounted at a well-known path
// plus the cluster CA cert). If that fails — typically because we're
// running outside the cluster during local development — it falls back
// to the user's kubeconfig file, honoring the KUBECONFIG environment
// variable and otherwise defaulting to ~/.kube/config.
//
// Returns a fully-initialized clientset, or an error describing the
// failure to authenticate against any cluster.
func newKubeClient() (*kubernetes.Clientset, error) {
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		kubeconfigPath := os.Getenv("KUBECONFIG")
		if kubeconfigPath == "" {
			homeDir, _ := os.UserHomeDir()
			kubeconfigPath = filepath.Join(homeDir, ".kube", "config")
		}
		restConfig, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
		if err != nil {
			return nil, fmt.Errorf("could not load kubeconfig: %w", err)
		}
		log.Println("Loaded local kubeconfig.")
	} else {
		log.Println("Loaded in-cluster config.")
	}
	return kubernetes.NewForConfig(restConfig)
}

// kafkaPayload is the JSON document we publish to the system-errors topic.
//
// The shape is backwards-compatible with the existing Python agent, which
// only reads the top-level "message" field. The additional structured
// fields (reason, involvedObject, count, ...) let downstream consumers do
// better routing or build richer LLM prompts later without forcing
// another schema migration.
type kafkaPayload struct {
	Message     string            `json:"message"`
	Reason      string            `json:"reason"`
	Namespace   string            `json:"namespace"`
	InvolvedObj map[string]string `json:"involvedObject"`
	Count       int32             `json:"count"`
	FirstSeen   string            `json:"firstTimestamp,omitempty"`
	LastSeen    string            `json:"lastTimestamp,omitempty"`
	Source      string            `json:"source"`
}

// formatEventMessage returns a single-line human-readable summary of a
// Kubernetes Warning event suitable for use as the LLM prompt input.
//
// Format:  "[Type] Reason Kind/Namespace/Name: Message"
// Example: "[Warning] BackOff Pod/default/checkout-7c9: Back-off restarting failed container"
func formatEventMessage(k8sEvent *corev1.Event) string {
	target := k8sEvent.InvolvedObject
	return fmt.Sprintf("[%s] %s %s/%s/%s: %s",
		k8sEvent.Type,
		k8sEvent.Reason,
		target.Kind, target.Namespace, target.Name,
		strings.TrimSpace(k8sEvent.Message))
}

// buildKafkaPayload converts a corev1.Event into the JSON payload we
// publish to Kafka. Pure transformation — no I/O, no errors.
func buildKafkaPayload(k8sEvent *corev1.Event) kafkaPayload {
	target := k8sEvent.InvolvedObject
	return kafkaPayload{
		Message:   formatEventMessage(k8sEvent),
		Reason:    k8sEvent.Reason,
		Namespace: k8sEvent.Namespace,
		InvolvedObj: map[string]string{
			"kind":      target.Kind,
			"name":      target.Name,
			"namespace": target.Namespace,
			"uid":       string(target.UID),
		},
		Count:     k8sEvent.Count,
		FirstSeen: k8sEvent.FirstTimestamp.Format(time.RFC3339),
		LastSeen:  k8sEvent.LastTimestamp.Format(time.RFC3339),
		Source:    "k8s-event-watcher",
	}
}

// buildDedupKey computes the cache key used to suppress duplicate
// publications for the same logical incident.
//
// Strategy: combine the involved object's UID with the event Reason. The
// UID is stable for the lifetime of the object (a Pod), so "BackOff on
// pod X" stays a single key no matter how many times the kubelet emits
// it during the crash loop. A different Reason on the same object
// (e.g. "Unhealthy") gets a separate key and will publish independently,
// because it represents a different signal worth waking the agent for.
//
// Some events have no UID (cluster-scoped resources, edge cases). For
// those we fall back to namespace/kind/name, which is also stable for
// the object's lifetime.
func buildDedupKey(k8sEvent *corev1.Event) string {
	target := k8sEvent.InvolvedObject
	identity := string(target.UID)
	if identity == "" {
		identity = target.Namespace + "/" + target.Kind + "/" + target.Name
	}
	return identity + "|" + k8sEvent.Reason
}

// getEnvOr returns the named environment variable, or the fallback when
// the variable is unset or empty.
func getEnvOr(envKey, fallback string) string {
	if value := os.Getenv(envKey); value != "" {
		return value
	}
	return fallback
}

// getEnvDuration parses a Go duration (e.g. "5m", "30s") from the named
// environment variable, returning the fallback when unset or unparseable.
func getEnvDuration(envKey string, fallback time.Duration) time.Duration {
	if raw := os.Getenv(envKey); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil {
			return parsed
		}
	}
	return fallback
}

// latestResourceVersion fetches the cluster's current Event
// resourceVersion.
//
// We do a List with Limit=1 not because we want the events themselves
// but because the returned ListMeta carries the resourceVersion as of
// the API server's current view. Starting our Watch from that RV
// guarantees we only receive events that occur AFTER bootstrap —
// anything that happened before the watcher started up is intentionally
// ignored, matching the "only new messages" requirement.
func latestResourceVersion(ctx context.Context, kubeClient *kubernetes.Clientset) (string, error) {
	listSnapshot, err := kubeClient.CoreV1().Events("").List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return "", err
	}
	return listSnapshot.ResourceVersion, nil
}

// processWatchStream pumps a single watch.Interface to completion: pulls
// each event off the channel, applies the Warning filter, runs the dedup
// check, and publishes survivors to Kafka.
//
// Returns:
//   - lastResourceVersion: the most recent RV we observed; the caller
//     uses this to resume the watch when reopening it.
//   - keepGoing: true if the caller should reopen the watch (channel
//     closed, or transient watch error). False on context cancellation,
//     which signals graceful shutdown.
//
// When the API server signals that our resourceVersion is too old (a
// watch.Error event, typically HTTP 410 Gone after the etcd compaction
// window has passed), we deliberately return lastResourceVersion="" so
// the caller knows to re-list and re-anchor at a fresh RV.
func processWatchStream(
	ctx context.Context,
	eventStream watch.Interface,
	lastResourceVersion string,
	dedup *ttlCache,
	producer *kafkaProducer,
) (string, bool) {
	defer eventStream.Stop()

	for {
		select {
		case <-ctx.Done():
			return lastResourceVersion, false

		case watchEvent, ok := <-eventStream.ResultChan():
			if !ok {
				log.Println("watch channel closed; reopening")
				return lastResourceVersion, true
			}
			if watchEvent.Type == watch.Error {
				log.Printf("watch error: %#v; re-listing for fresh resourceVersion", watchEvent.Object)
				return "", true
			}

			k8sEvent, isEvent := watchEvent.Object.(*corev1.Event)
			if !isEvent {
				continue
			}
			if k8sEvent.ResourceVersion != "" {
				lastResourceVersion = k8sEvent.ResourceVersion
			}

			if watchEvent.Type != watch.Added && watchEvent.Type != watch.Modified {
				continue
			}
			if k8sEvent.Type != corev1.EventTypeWarning {
				continue
			}

			dedupKey := buildDedupKey(k8sEvent)
			if !dedup.firstSighting(dedupKey) {
				continue
			}

			payloadBytes, err := json.Marshal(buildKafkaPayload(k8sEvent))
			if err != nil {
				log.Printf("marshal error: %v", err)
				continue
			}
			if err := producer.Publish(ctx, dedupKey, payloadBytes); err != nil {
				log.Printf("kafka publish error: %v", err)
			} else {
				log.Printf("published warning %s", dedupKey)
			}
		}
	}
}

// runWatchLoop is the long-lived driver: it opens a watch, hands it to
// processWatchStream, and reopens whenever the stream ends.
//
// Reasons the inner watch can end:
//   - The Kubernetes API server periodically closes long-running watches
//     (typically after a few minutes). Normal — just reopen with the
//     same resourceVersion and pick up where we left off.
//   - The resourceVersion becomes too old (HTTP 410 Gone, surfaced as a
//     watch.Error). processWatchStream returns RV="" so we re-list to
//     get a current RV. Some events between the old RV and the new RV
//     may be missed in this case; that's the trade-off for not
//     replaying full history.
//   - The context is cancelled (SIGINT/SIGTERM). We return cleanly.
func runWatchLoop(
	ctx context.Context,
	kubeClient *kubernetes.Clientset,
	dedup *ttlCache,
	producer *kafkaProducer,
) error {
	resourceVersion, err := latestResourceVersion(ctx, kubeClient)
	if err != nil {
		return fmt.Errorf("initial list: %w", err)
	}
	log.Printf("Bootstrap: ignoring history. Watching from resourceVersion=%s", resourceVersion)

	for {
		if ctx.Err() != nil {
			return nil
		}

		eventStream, err := kubeClient.CoreV1().Events("").Watch(ctx, metav1.ListOptions{
			ResourceVersion:     resourceVersion,
			Watch:               true,
			AllowWatchBookmarks: true,
		})
		if err != nil {
			log.Printf("watch open failed: %v; retrying in 3s", err)
			time.Sleep(3 * time.Second)
			continue
		}

		var keepGoing bool
		resourceVersion, keepGoing = processWatchStream(ctx, eventStream, resourceVersion, dedup, producer)
		if !keepGoing {
			return nil
		}
		if resourceVersion == "" {
			refreshedRV, err := latestResourceVersion(ctx, kubeClient)
			if err != nil {
				log.Printf("re-list failed: %v; retrying in 3s", err)
				time.Sleep(3 * time.Second)
				continue
			}
			resourceVersion = refreshedRV
			log.Printf("Re-anchored watch at resourceVersion=%s", resourceVersion)
		}
	}
}

// main wires the components together: kube client, dedup cache, kafka
// producer, signal handler — then blocks in runWatchLoop until shutdown.
func main() {
	kubeClient, err := newKubeClient()
	if err != nil {
		log.Fatalf("kube client: %v", err)
	}

	dedup := newTTLCache(getEnvDuration("DEDUP_TTL", 5*time.Minute))

	producer := newKafkaProducer(
		os.Getenv("KAFKA_BOOTSTRAP_SERVERS"),
		getEnvOr("KAFKA_TOPIC", "system-errors"),
	)
	defer producer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		signalChan := make(chan os.Signal, 1)
		signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)
		<-signalChan
		log.Println("Shutdown requested.")
		cancel()
	}()

	if err := runWatchLoop(ctx, kubeClient, dedup, producer); err != nil {
		log.Fatalf("watch loop: %v", err)
	}
}
