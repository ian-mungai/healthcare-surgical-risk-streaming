project_name         = "healthcare_surgical_risk_streaming"
environment          = "dev"
github_repository    = "ian-mungai/healthcare-surgical-risk-streaming"
github_owner_id      = "29179213"
github_repository_id = "1463269414"

# No workload has an AWS role. Airbyte writes to AIStor with the static key of its own account and reads the publisher's dataset with no key, and every other
# workload takes short-lived AIStor keys from the user that compose/workload_grants.json gives it.
workloads = {}
