package internal

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"log/slog"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"time"
)

func SetupKubeClient(config string) (client.Client, *kubernetes.Clientset, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", config)
	if err != nil {
		slog.Error("Failed to build kubeconfig", slog.Any("error", err))
		return nil, nil, err
	}
	kubeClient, err := client.New(cfg, client.Options{}) //get a standard client
	if err != nil {
		slog.Error("Failed to create kubernetes client", slog.Any("error", err))
		return nil, nil, err
	}
	clientSet, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		slog.Error("Failed to create kubernetes clientset", slog.Any("error", err))
		return nil, nil, err
	}
	return kubeClient, clientSet, nil
}

func SetupInformers(SchedulerChan chan SchedulerMessage, DeschedulerChan chan DeSchedulerMessage, schedulerName string, clientSet *kubernetes.Clientset, stopCh <-chan struct{}) (informers.SharedInformerFactory, error) {
	informerFactory := informers.NewSharedInformerFactory(clientSet, time.Minute*10)
	slog.Info("setting up informers")
	nodeInformer := informerFactory.Core().V1().Nodes().Informer()
	// TODO: This wasn't really needed here but in the future we can optimize the info we have on nodes without needing to call the API server or query the full cache.
	nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{})

	podInformer := informerFactory.Core().V1().Pods().Informer()
	podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj interface{}) {
			slog.Debug("Deleting pod", slog.String("pod", obj.(*v1.Pod).Name))
			pod, ok := obj.(*v1.Pod)
			if !ok {
				slog.Error("Failed to convert to pod", slog.Any("obj", obj))
			} else {
				if pod.Spec.NodeName != "" {
					msg := DeSchedulerMessage{
						PodName:  pod.Name,
						NodeName: pod.Spec.NodeName,
					}
					DeschedulerChan <- msg
				}
			}
		},
		AddFunc: func(obj interface{}) {
			slog.Info("pod added to the informer cache")
			// for scheduling purposes we only care about pod creation events
			pod, ok := obj.(*v1.Pod)
			if !ok {
				slog.Error("Failed to convert to pod", slog.Any("obj", obj))
			}
			// only schedule pods that are not assigned to a node and are meant for our scheduler
			if pod.Spec.NodeName == "" && pod.Spec.SchedulerName == schedulerName {
				slog.Info("pod added to scheduler queue", slog.String("name", schedulerName))
				priority := int32(0)
				if pod.Spec.Priority != nil {
					priority = *pod.Spec.Priority
				}
				msg := SchedulerMessage{
					PodName:           pod.Name,
					SchedulerName:     pod.Spec.SchedulerName,
					PodAnnotations:    pod.Annotations,
					Priority:          priority,
					PriorityClassName: pod.Spec.PriorityClassName,
				}
				SchedulerChan <- msg
			}
		},
	})
	informerFactory.Start(stopCh)
	if !cache.WaitForCacheSync(stopCh, podInformer.HasSynced) {
		panic("failed to sync cache")
	}
	if !cache.WaitForCacheSync(stopCh, nodeInformer.HasSynced) {
		panic("failed to sync cache")
	}
	slog.Info("informers synced")
	return informerFactory, nil
}
