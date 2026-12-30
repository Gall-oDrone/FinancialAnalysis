# Apache Airflow (Development)

This folder contains the Helm values and RBAC used by the GitHub Actions deployment workflow
(`.github/workflows/deploy-development.yml`) to install or upgrade Apache Airflow in the
development EKS cluster. The DAGs themselves live in [`dags/`](../../dags/README.md).

## Files

- `values-development.yaml`: baseline Airflow configuration with:
  - pinned Airflow version (matches `services/airflow/Dockerfile` used locally)
  - webserver, scheduler, and worker replicas
  - ALB ingress configuration
  - DAG git-sync settings (`subPath: dags`)
  - `AIRFLOW_VAR_FA_*` env entries consumed by `dags/financial_pipeline/config.py`
- `rbac-pod-launcher.yaml`: Role/RoleBinding that lets the Airflow workers (namespace `airflow`)
  launch `KubernetesPodOperator` pods in `financial-analysis-dev`, where the
  `financial-analysis-config` ConfigMap and `financial-analysis-secrets` Secret live.

## Notes

- Replace the default admin credentials before using in shared environments.
- Update `ingress.web.hosts` with a real DNS name for your environment.
- If DAGs come from a private repository, configure git-sync credentials
  (for example, via Kubernetes Secret and chart values).
- Fill in the `AIRFLOW_VAR_FA_AWS_*_BUCKET` values (or set them as Airflow Variables in the UI)
  before un-pausing the DAGs; see `dags/README.md` for the full settings table.
- Prefer IRSA for S3 access: create a service account in `financial-analysis-dev` annotated with
  an IAM role and set `AIRFLOW_VAR_FA_K8S_SERVICE_ACCOUNT` to its name.
