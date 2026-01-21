package internal

import (
	"context"
	"errors"
	"github.com/cenkalti/backoff/v4"
	v1 "k8s.io/api/core/v1"
	v2 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"log/slog"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sync"
	"time"
)

var (
	PodGroupAnnotationKey = "scheduler.alpha.kubernetes.io/pod-group"
)

var (
	SchedulingLock = &sync.Mutex{}

	NodePodMappings      = make(map[string]v1.Pod)
	NodePodMappingsMutex = &sync.Mutex{}

	PodGroupPods      = make(map[string][]v1.Pod)
	PodGroupPodsMutex = &sync.Mutex{}
)

type Scheduler struct {
	ClientSet          *kubernetes.Clientset
	Client             client.Client
	incomingChan       chan SchedulerMessage
	internalRetryQueue chan SchedulerMessage // buffered channel for retrying failed scheduling attempts
	backoff            *backoff.ExponentialBackOff
	name               string
}

// TODO: All of this isn't really needed but may be useful in the future
type SchedulerMessage struct {
	PodName           string
	PodNamespace      string
	SchedulerName     string
	PodAnnotations    map[string]string
	Priority          int32
	PriorityClassName string
}

type DeSchedulerMessage struct {
	PodName  string
	NodeName string
}

func NewScheduler(clientSet *kubernetes.Clientset, client client.Client, infr informers.SharedInformerFactory, name string) *Scheduler {
	expBackoff := backoff.NewExponentialBackOff()
	expBackoff.InitialInterval = 100 * time.Millisecond // should be configurable
	expBackoff.MaxInterval = 5 * time.Second
	return &Scheduler{
		ClientSet:          clientSet,
		Client:             client,
		incomingChan:       make(chan SchedulerMessage, 100),
		internalRetryQueue: make(chan SchedulerMessage, 100),
		name:               name,
		backoff:            expBackoff,
	}
}

func (s *Scheduler) deschedule(pod DeSchedulerMessage) error {
	// When a pod gets deleted we need to update our internal mappings to free up the node
	NodePodMappingsMutex.Lock()
	defer NodePodMappingsMutex.Unlock()
	delete(NodePodMappings, pod.NodeName)
	slog.Info("Descheduled pod from node", slog.String("pod", pod.PodName), slog.String("node", pod.NodeName))
	return nil
}

func (s *Scheduler) preempt(pod *v1.Pod) (preempt bool, node string) {
	// We check if the new pod to schedule has a higher priority over any other assigned pod
	NodePodMappingsMutex.Lock()
	defer NodePodMappingsMutex.Unlock()

	for nodeName, assignedPod := range NodePodMappings {
		if assignedPod.Spec.Priority != nil && pod.Spec.Priority != nil {
			if *pod.Spec.Priority > *assignedPod.Spec.Priority {
				slog.Info("Preempting pod on node", slog.String("node", nodeName), slog.String("preemptedPod", assignedPod.Name), slog.String("newPod", pod.Name))
				return true, nodeName
			}
		}
		// If priorityClasses are set we need to look up to compare to values
		if pod.Spec.PriorityClassName != "" {
			pc, err := s.ClientSet.SchedulingV1().PriorityClasses().Get(context.TODO(), pod.Spec.PriorityClassName, metav1.GetOptions{})
			if err != nil {
				slog.Error("Failed to get priority class for pod", slog.String("pod", pod.Name), slog.Any("error", err))
				continue
			}
			if assignedPod.Spec.PriorityClassName == "" {
				pcValue := pc.Value
				assignedPCValue := *assignedPod.Spec.Priority
				if pcValue > assignedPCValue {
					return true, nodeName
				}
			} else {
				assignedPc, err := s.ClientSet.SchedulingV1().PriorityClasses().Get(context.TODO(), assignedPod.Spec.PriorityClassName, metav1.GetOptions{})
				if err != nil {
					slog.Error("Failed to get priority class for assigned pod", slog.String("pod", assignedPod.Name), slog.Any("error", err))
					continue
				}
				if pc.Value > assignedPc.Value {
					return true, nodeName
				}
			}
		}
	}
	return false, ""
}

// retryGangSchedule will look for pods with the same pod group annotation and schedule them together only if
// they can all be scheduled. Since we normally handle pods at one time we will need to use a window to aggregate all possible pods
// with the given pod annotation. For example, if we create 10 pods within 1 second we assume all those pods are part of the same group if
// they have the same pod group annotation.
// If someone creates another pod with the same group annotation but 30 minutes later we can only consider it part of the same pod group if everything
// is still pending. There's a lot more logic to implement here but we will keep it simple for now
//
// 1. aggregate all pods within a window (e.g., 2 seconds) that have the same pod group annotation
// 2. check if all pods in the group can be scheduled
// 3. if yes, schedule them all
// 4. if no, return error and retry later (requeue / backoff)
func (s *Scheduler) retryGangSchedule(pod SchedulerMessage) error {
	ns := pod.PodNamespace
	if ns == "" {
		ns = "default"
	}
	slog.Info("Starting scheduling for pod", slog.String("pod", pod.PodName), slog.String("namespace", ns))
	podObj, err := s.ClientSet.CoreV1().Pods(ns).Get(context.TODO(), pod.PodName, metav1.GetOptions{})
	if err != nil {
		slog.Error("Failed to get pod, will retry", slog.Any("error", err))
		return errors.New("failed to get pod")
	}
	if podObj.Spec.NodeName != "" {
		slog.Info("Pod already assigned to a node, skipping scheduling", slog.String("pod", pod.PodName), slog.String("node", podObj.Spec.NodeName))
		return nil
	}
	// Check for pod group annotation
	podGroup, exists := podObj.Annotations[PodGroupAnnotationKey]
	if !exists {
		slog.Info("Pod does not have pod group annotation, falling back to normal scheduling", slog.String("pod", pod.PodName))
		return s.retryableSchedule(pod)
	}

	// This is definitely not going to be ideal for very large clusters with 5k nodes for example but we'll do it here for now.
	allPods, err := s.ClientSet.CoreV1().Pods(ns).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		slog.Error("Failed to list pods", slog.Any("error", err))
		return errors.New("failed to list pods")
	}

	// Collect all pods in this pod group
	var podGroupPods []v1.Pod
	for _, p := range allPods.Items {
		if pgAnnotation, ok := p.Annotations[PodGroupAnnotationKey]; ok && pgAnnotation == podGroup {
			// Only include pods that match our scheduler name and are not yet scheduled
			if p.Spec.SchedulerName == s.name {
				podGroupPods = append(podGroupPods, p)
			}
		}
	}

	slog.Info("Found pods in pod group",
		slog.String("podGroup", podGroup),
		slog.Int("totalPods", len(podGroupPods)),
		slog.String("currentPod", pod.PodName))
	// For simplicity, we will attempt to schedule all pods in the group now
	// In a real implementation, we would want to wait for a window to aggregate more pods
	nodes, err := s.ClientSet.CoreV1().Nodes().List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		slog.Error("Failed to list nodes, will retry", slog.Any("error", err))
		return errors.New("failed to list nodes")
	}

	if len(nodes.Items) == 0 {
		slog.Error("No nodes available for scheduling, requeuing") //TODO: Add requeue logic to update the pod with a delay label
		return errors.New("no nodes available for scheduling")
	}
	candidateNodes := make(map[string]string) // podName -> nodeName
	podsToSchedule := make(map[string]v1.Pod) // podName -> pod object

	SchedulingLock.Lock()
	defer SchedulingLock.Unlock()

	for _, pgPod := range podGroupPods {
		if pgPod.Spec.NodeName != "" {
			slog.Info("Pod already assigned to a node, skipping", slog.String("pod", pgPod.Name), slog.String("node", pgPod.Spec.NodeName))
			continue
		}

		podsToSchedule[pgPod.Name] = pgPod
		var foundNode bool

		// For each pod, find a candidate node that's not already occupied or tentatively allocated
		for _, node := range nodes.Items {
			NodePodMappingsMutex.Lock()
			_, existsInMap := NodePodMappings[node.Name]
			NodePodMappingsMutex.Unlock()

			// Check if this node is already tentatively allocated to another pod in this group
			_, existsInCandidates := candidateNodes[node.Name]

			if !existsInMap && !existsInCandidates {
				slog.Info("Found candidate node for pod", slog.String("pod", pgPod.Name), slog.String("node", node.Name))
				candidateNodes[node.Name] = pgPod.Name
				foundNode = true
				break
			}
		}

		// If we didn't find a candidate node for this pod, we cannot schedule the entire group
		if !foundNode {
			slog.Info("Failed to find candidate node for pod in group, cannot schedule pod group",
				slog.String("pod", pgPod.Name),
				slog.String("podGroup", podGroup),
				slog.Int("podsInGroup", len(podGroupPods)),
				slog.Int("candidatesFound", len(candidateNodes)))
			return errors.New("insufficient nodes available for pod group")
		}
	}

	slog.Info("All pods in group have candidate nodes, proceeding to bind",
		slog.String("podGroup", podGroup),
		slog.Int("podsToSchedule", len(podsToSchedule)))

	boundPods := make(map[string]string) // track successful bindings for potential rollback
	for nodeName, podName := range candidateNodes {
		p := podsToSchedule[podName]
		node := getNodeByName(nodes.Items, nodeName)
		if node == nil {
			slog.Error("Node not found", slog.String("node", nodeName))
			// TODO: Rollback already bound pods
			return errors.New("node not found")
		}

		ctx, _ := context.WithDeadline(context.TODO(), time.Now().Add(1*time.Second))
		slog.Info("Binding pod to node", slog.String("pod", podName), slog.String("node", nodeName))
		err = s.BindPod(ctx, p, *node)
		if err != nil {
			slog.Error("Failed to bind pod to node", slog.String("pod", podName), slog.String("node", nodeName), slog.Any("error", err))
			// TODO: Rollback already bound pods in boundPods
			return errors.New("failed to bind pod to node")
		}
		boundPods[nodeName] = podName
		slog.Info("Successfully bound pod to node", slog.String("pod", podName), slog.String("node", nodeName))
	}

	// Phase 3: Update NodePodMappings to reflect the bindings
	NodePodMappingsMutex.Lock()
	for nodeName, podName := range boundPods {
		pod := podsToSchedule[podName]
		NodePodMappings[nodeName] = pod
		slog.Info("Updated node-pod mapping", slog.String("pod", podName), slog.String("node", nodeName))
	}
	NodePodMappingsMutex.Unlock()

	slog.Info("Successfully scheduled all pods in pod group", slog.String("podGroup", podGroup), slog.Int("podsScheduled", len(boundPods)))
	return nil
}

func (s *Scheduler) retryableSchedule(pod SchedulerMessage) error {
	SchedulingLock.Lock()
	defer SchedulingLock.Unlock()
	ns := pod.PodNamespace
	if ns == "" {
		ns = "default"
	}
	slog.Info("Starting scheduling for pod", slog.String("pod", pod.PodName), slog.String("namespace", ns))
	podObj, err := s.ClientSet.CoreV1().Pods(ns).Get(context.TODO(), pod.PodName, metav1.GetOptions{})
	if err != nil {
		slog.Error("Failed to get pod, will retry", slog.Any("error", err))
		return errors.New("failed to get pod")
	}
	if podObj.Spec.NodeName != "" {
		slog.Info("Pod already assigned to a node, skipping scheduling", slog.String("pod", pod.PodName), slog.String("node", podObj.Spec.NodeName))
		return nil
	}
	slog.Info("fetching node list")
	nodes, err := s.ClientSet.CoreV1().Nodes().List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		slog.Error("Failed to list nodes, will retry", slog.Any("error", err))
		return errors.New("failed to list nodes")
	}
	// Scheduler assumes 1 pod per node right now (no cpu or mem assumptions)
	if len(nodes.Items) == 0 {
		slog.Error("No nodes available for scheduling, requeuing") //TODO: Add requeue logic to update the pod with a delay label
		return errors.New("no nodes available for scheduling")
	}
	slog.Info("looking through nodes to schedule pod", slog.String("pod", pod.PodName))
	var scheduled bool
	for _, node := range nodes.Items {
		slog.Info("checking node for scheduling", slog.String("node", node.Name))
		NodePodMappingsMutex.Lock()
		_, exists := NodePodMappings[node.Name]
		slog.Debug("current node mappings", slog.Any("mappings", NodePodMappings))
		NodePodMappingsMutex.Unlock()

		// If node is not already assigned a pod, assign this pod to it
		// TODO: This does not account for pod group yet.
		if !exists {
			ctx, _ := context.WithDeadline(context.TODO(), time.Now().Add(1*time.Second))
			slog.Info("Binding pod to node", slog.String("pod", pod.PodName), slog.String("node", node.Name))
			err = s.BindPod(ctx, *podObj, node)
			if err != nil {
				slog.Error("Failed to bind pod to node", slog.Any("error", err))
				continue
			}
			slog.Info("Pod successfully bound to node, updating internal mappings", slog.String("pod", pod.PodName), slog.String("node", node.Name))
			NodePodMappingsMutex.Lock()
			NodePodMappings[node.Name] = *podObj
			NodePodMappingsMutex.Unlock()
			slog.Info("Updated internal node-pod mappings", slog.String("pod", pod.PodName), slog.String("node", node.Name))
			scheduled = true
			break
		}
	}

	if scheduled {
		return nil
	}

	// If all nodes are assigned, check for preemption
	// preemption will do a simple evict, then bind the new pod to the node. Short grace period for deletion here.
	// TODO: probably want to improve the idempotency of the eviction / binding process here
	slog.Info("All nodes occupied, checking for preemption", slog.String("pod", pod.PodName))
	preempt, preemptNode := s.preempt(podObj)
	if preempt {
		NodePodMappingsMutex.Lock()
		// get activePod on the node to be preempted
		activePod := NodePodMappings[preemptNode]
		NodePodMappingsMutex.Unlock()

		// Evict the activePod
		eviction := &v2.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      activePod.Name,
				Namespace: activePod.Namespace,
			},
			DeleteOptions: &metav1.DeleteOptions{
				GracePeriodSeconds: ptr.To[int64](4),
			},
		}
		slog.Info("Attempting to evict pod for preemption", slog.String("pod", activePod.Name), slog.String("namespace", activePod.Namespace))
		if err = s.ClientSet.CoreV1().Pods(activePod.Namespace).
			EvictV1(context.TODO(), eviction); err != nil {
			slog.Error("Failed to evict pod for preemption", slog.String("pod", activePod.Name), slog.Any("error", err))
			return errors.New("failed to evict pod for preemption")
		}
		slog.Info("Successfully evicted pod for preemption", slog.String("pod", activePod.Name))
		node := getNodeByName(nodes.Items, preemptNode)
		ctx, _ := context.WithDeadline(context.TODO(), time.Now().Add(1*time.Second))
		err = s.BindPod(ctx, *podObj, *node)
		if err != nil {
			slog.Error("Failed to bind pod to node", slog.Any("error", err))
			return errors.New("failed to bind pod to node")
		}
		NodePodMappingsMutex.Lock()
		NodePodMappings[preemptNode] = *podObj
		NodePodMappingsMutex.Unlock()
		slog.Info("Successfully bound pod to node", slog.String("pod", pod.PodName), slog.String("node", node.Name))
		return nil
	}

	// No nodes available and no preemption possible
	slog.Info("No nodes available for scheduling and no preemption possible", slog.String("pod", pod.PodName))
	return errors.New("no nodes available for scheduling")
}

func getNodeByName(nodes []v1.Node, name string) *v1.Node {
	for _, node := range nodes {
		if node.Name == name {
			return &node
		}
	}
	return nil
}

func (s *Scheduler) DescheduleLoop(ctx context.Context, podChan chan DeSchedulerMessage) {
	for {
		select {
		case <-ctx.Done():
			slog.Info("Shutting down descheduler loop")
		case msg := <-podChan:
			slog.Info("Received descheduling request", slog.String("pod", msg.PodName), slog.String("node", msg.NodeName))
			backoff.Retry(func() error {
				return s.deschedule(msg)
			}, s.backoff)
		}
	}
}

// SchedulerLoop A Scheduler loop is an infinite loop that will wait for add events from pods on our informer cache.
// When a pod is added the channel will get the event which then we will perform the scheduling process if it is in fact
// not assigned to a node already and if the scheduler name matches our scheduler name.
func (s *Scheduler) SchedulerLoop(ctx context.Context, podChan chan SchedulerMessage) {
	for {
		select {
		case <-ctx.Done():
			slog.Info("Shutting down scheduler loop")
		case msg := <-podChan:
			slog.Info("Received scheduling request", slog.String("pod", msg.PodName), slog.String("namespace", msg.PodNamespace))
			backoff.Retry(func() error {
				if anno, _ := msg.PodAnnotations[PodGroupAnnotationKey]; anno != "" {
					return s.retryGangSchedule(msg)
				}
				return s.retryableSchedule(msg)
			}, s.backoff)
		}
	}
}

func (s *Scheduler) BindPod(ctx context.Context, pod v1.Pod, node v1.Node) error {
	binding := &v1.Binding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.Name,
			Namespace: pod.Namespace,
		},
		Target: v1.ObjectReference{
			Kind: "Node",
			Name: node.Name,
		},
	}

	return s.ClientSet.CoreV1().
		Pods(pod.Namespace).
		Bind(ctx, binding, metav1.CreateOptions{})
}
