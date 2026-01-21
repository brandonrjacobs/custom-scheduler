#!/bin/bash

# This script deploys the custom scheduler to a Kubernetes cluster
# Usage: ./install.sh <namespace> <scheduler-name>

set -e

NAMESPACE=$1
SCHEDULER_NAME=$2
INSTALL_DIR="./install"

if [ -z "$NAMESPACE" ] || [ -z "$SCHEDULER_NAME" ]; then
  echo "Usage: $0 <namespace> <scheduler-name>"
  echo "Example: $0 scheduler-system multi-node-scheduler"
  exit 1
fi

echo "========================================="
echo "Custom Scheduler Installation"
echo "========================================="
echo "Namespace: $NAMESPACE"
echo "Scheduler Name: $SCHEDULER_NAME"
echo ""

# Build and load Docker image into kind cluster
echo "Building Docker image..."
docker build -t custom-scheduler:local .

echo "Loading image into kind cluster..."
CLUSTER_NAME=$(kubectl config current-context | sed 's/kind-//')
kind load docker-image custom-scheduler:local --name "$CLUSTER_NAME"

echo "Creating namespace '$NAMESPACE'..."
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

echo "Applying RBAC configuration..."
sed -e "s/{{NAMESPACE}}/$NAMESPACE/g" -e "s/{{SCHEDULER_NAME}}/$SCHEDULER_NAME/g" \
  "$INSTALL_DIR/rbac.yaml" | kubectl apply -f -

echo "Applying scheduler deployment..."
sed -e "s/{{NAMESPACE}}/$NAMESPACE/g" -e "s/{{SCHEDULER_NAME}}/$SCHEDULER_NAME/g" \
  "$INSTALL_DIR/deployment.yaml" | kubectl apply -f -

echo ""
echo "========================================="
echo "Installation Complete!"
echo "========================================="
echo "Check deployment status:"
echo "  kubectl get pods -n $NAMESPACE"
echo ""
echo "View logs:"
echo "  kubectl logs -n $NAMESPACE -l app=$SCHEDULER_NAME -f"
echo ""
echo "To use this scheduler, set 'schedulerName: $SCHEDULER_NAME' in your pod spec"
echo "========================================="
