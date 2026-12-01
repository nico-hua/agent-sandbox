"""Container resource specifications and per-database reservation budgets."""

from dataclasses import dataclass

from control_plane.domain.sandbox import SandboxNetwork, SandboxResources


@dataclass(frozen=True)
class ResourceCost:
    """Count the resources reserved for one container or an entire creation transaction."""

    cpu_millis: int
    memory_mib: int
    pids: int
    containers: int

    def __post_init__(self) -> None:
        """Each reservation dimension counts a positive integral quantity."""
        for name, value in vars(self).items():
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True)
class ResourceBudget:
    """Limit each reservation dimension independently within one lifecycle database."""

    cpu_millis: int | None = None
    memory_mib: int | None = None
    pids: int | None = None
    containers: int | None = None

    def __post_init__(self) -> None:
        """Accept omitted limits and strict positive integers for configured limits."""
        for name, value in vars(self).items():
            if value is not None and (type(value) is not int or value <= 0):
                raise ValueError(f"{name} budget must be a positive integer")

    @property
    def enabled(self) -> bool:
        """Return whether any configured limit requires known costs for admission."""
        return any(value is not None for value in vars(self).values())


def container_costs(resources: SandboxResources, network: SandboxNetwork) -> dict[str, ResourceCost]:
    """Select the actual container roles and their limits for the requested network policy."""
    roles = {
        "container": ResourceCost(resources.cpu_millis, resources.memory_mib, 64, 1),
        "proxy": ResourceCost(500, 64, 32, 1),
    }
    if network.allow_domains:
        roles["egress"] = ResourceCost(500, 128, 32, 1)
    return roles


def creation_cost(resources: SandboxResources, network: SandboxNetwork) -> ResourceCost:
    """Sum the same container specifications used to configure the runtime."""
    roles = container_costs(resources, network).values()
    return ResourceCost(
        cpu_millis=sum(role.cpu_millis for role in roles),
        memory_mib=sum(role.memory_mib for role in roles),
        pids=sum(role.pids for role in roles),
        containers=sum(role.containers for role in roles),
    )
