#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NS="${K8S_NAMESPACE:-bigdata-lambda}"

echo "[deploy_k8s] Building Superset dashboard zip..."
python3 "${PROJECT_DIR}/superset/build_dashboard_zip.py"

echo "[deploy_k8s] Applying namespace and ConfigMaps..."
kubectl apply -f "${PROJECT_DIR}/k8s/00-namespace.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/01-configmaps.yaml"

echo "[deploy_k8s] Deploying HDFS, Zookeeper/Kafka, and Cassandra..."
kubectl apply -f "${PROJECT_DIR}/k8s/02-hdfs.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/03-kafka.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/04-cassandra.yaml"

echo "[deploy_k8s] Waiting for HDFS NameNode, Kafka, and Cassandra..."
kubectl rollout status statefulset/hdfs-namenode -n "${NS}" --timeout=300s
kubectl rollout status statefulset/zookeeper -n "${NS}" --timeout=300s
kubectl rollout status statefulset/kafka -n "${NS}" --timeout=300s
kubectl rollout status statefulset/cassandra -n "${NS}" --timeout=420s

echo "[deploy_k8s] Running Kafka topic and Cassandra schema init jobs..."
kubectl delete job kafka-topics-init cassandra-schema-init -n "${NS}" --ignore-not-found
kubectl apply -f "${PROJECT_DIR}/k8s/jobs/kafka-topics-job.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/jobs/cassandra-init-job.yaml"
kubectl wait --for=condition=complete job/kafka-topics-init -n "${NS}" --timeout=180s
kubectl wait --for=condition=complete job/cassandra-schema-init -n "${NS}" --timeout=180s

echo "[deploy_k8s] Deploying Spark, Trino, Superset, and Monitoring..."
kubectl apply -f "${PROJECT_DIR}/k8s/05-spark.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/06-trino-superset.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/07-monitoring.yaml"

kubectl rollout status deployment/spark-master -n "${NS}" --timeout=300s
kubectl rollout status deployment/spark-worker -n "${NS}" --timeout=300s
kubectl rollout status deployment/trino -n "${NS}" --timeout=300s
kubectl rollout status deployment/superset -n "${NS}" --timeout=300s

echo "[deploy_k8s] Initializing Superset Trino connection & dashboard..."
SUPERSET_POD="$(kubectl get pods -n "${NS}" -l app=superset -o jsonpath='{.items[0].metadata.name}')"
kubectl exec -n "${NS}" "${SUPERSET_POD}" -- /bin/bash /app/superset_assets/superset_init.sh

echo ""
echo "=== Deployment Complete (Namespace: ${NS}) ==="
echo "  HDFS NameNode UI : http://localhost:9870"
echo "  Spark Master UI  : http://localhost:8080"
echo "  Spark History UI : http://localhost:18081"
echo "  Trino UI         : http://localhost:8085"
echo "  Apache Superset  : http://localhost:8090  (admin / admin)"
echo "  Grafana UI       : http://localhost:3000  (admin / admin)"
echo "  Kafka External   : localhost:29092"
