from __future__ import annotations

from prefect.client.orchestration import get_client

from orchestrator.config import ARTIFACT_DEPLOYMENT_FULL_NAMES

EXPECTED_DEPLOYMENTS = set(ARTIFACT_DEPLOYMENT_FULL_NAMES)


def deployments_are_registered() -> bool:
    """Return whether the two expected served deployments are present in Prefect."""

    with get_client(sync_client=True) as client:
        flows = {str(flow.id): flow.name for flow in client.read_flows(limit=20)}
        deployments = client.read_deployments(limit=20)

    registered = {
        f"{flows.get(str(deployment.flow_id), '')}/{deployment.name}" for deployment in deployments
    }
    return EXPECTED_DEPLOYMENTS.issubset(registered)


def main() -> None:
    """Exit successfully only when the two expected deployments are registered."""

    raise SystemExit(0 if deployments_are_registered() else 1)


if __name__ == "__main__":
    main()
