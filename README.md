# Custom Scheduler
The custom scheduler is a basic implementation that watches for pods and performs a small set of actions

## Running locally
There's two ways to run this locally:
1. Set your local k8s cluster up and set your KUBECONFIG environment variable to the path of 
your kubeconfig file. Then run `go run main.go`
2. Run the install script in the /install folder to deploy it into the k8s cluster assuming you are using a kind cluster.

## Scheduling logic
1. Watches for pods that are created using the asigned "Scheduler Name" of this scheduler. The scheduler name is configurable for the deployment. 
2. When a pod comes in, we look at the set of nodes in the given cluster and check an internal mapping of pod -> node to see if there are any nodes available. Ignoring CPU or memory or other resources (etc.)
3. If a node is available, we assign it, then perform the binding action on the pod to the node and update our mapping.

## Preemption
If preemption is needed, meaning all nodes are full, we look at the assigned priorityClassName and Priority value of the pod. 

Currently, no priority of nodes is given for preemption, it's a first come first seve in terms of who to preempt from.

## Gang Scheduling
Currently gang scheduling only works as a point in time snapshot; since it works on pods individually it doesn't accurently know how to 
group everything with the given pod group annotation. meaning if you submit 5 pods and it just happens to have 3 of them in the group when it tries to schedule it will but 
when it gets all 5 it won't be able to preempt the other 2 to make room for the full gang.

This is left half implemented. 

## TODOs
- Currently doesn't work off of any higher level abstractions like deployments or statefulsets which is probably fine. 
- Requeuing logic doesn't work yet but is setup to build that. Exponential backoff exists to handle intermittent k8s errors like precondition failed etc.
- Add metrics for scheduling latency, preemption counts, etc.

### Retries
As hinted above, we should implement proper requeuing mechanisms and idempotency similar to how the controller-runtime
does it for controllers. Meaning, we should implement an exponential backoff and retry loop and also make sure 
we handle error cases that are not retryable.
