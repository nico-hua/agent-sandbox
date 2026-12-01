"""Stable domain errors for sandbox operations."""

from dataclasses import dataclass
from enum import Enum


class CreationResourceState(str, Enum):
    """Describe the evidence available about resources after creation failure."""

    UNCHANGED = "unchanged"
    ROLLED_BACK = "rolled_back"
    REMAINING = "remaining"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class CleanupIssue:
    """Retain fixed diagnostic categories without backend messages or identities."""

    resource_kind: str
    stage: str
    error_type: str


@dataclass(frozen=True)
class CreationFailureInfo:
    """Provide immutable recovery evidence independently of public error types."""

    phase: str
    resource_state: CreationResourceState
    cleanup_issues: tuple[CleanupIssue, ...] = ()
    # All submitted creates have returned an identity, or no create was submitted.
    submissions_settled: bool = False


class SandboxError(RuntimeError):
    """Base class for stable sandbox operation failures."""

    creation_failure: CreationFailureInfo | None = None


class SandboxInstanceLimitExceeded(SandboxError):
    """Reject pending insertion when the persistent instance registry is full."""


class SandboxResourceBudgetExceeded(SandboxError):
    """Reject a reservation that cannot fit within the configured database budget."""


class SandboxCreateCapacityExceeded(SandboxError):
    """Reject a creation before allocating an identity when Service admission is full."""


class SandboxCreateQueueFull(SandboxCreateCapacityExceeded):
    """Reject a cold-path arrival when all foreground waiting places are occupied."""


class SandboxCreateQueueTimeout(SandboxCreateCapacityExceeded):
    """Report expiration of the bounded wait for a foreground creation opportunity."""


class SandboxCreateClientDisconnected(SandboxError):
    """Withdraw a passive foreground waiter whose caller has closed its transport."""


class SandboxEnvironmentNotRegistered(SandboxError):
    """Reject an unregistered environment before creating resources or allocating identity."""

    creation_failure = CreationFailureInfo("check_environment", CreationResourceState.UNCHANGED)


class SandboxImageUnavailable(SandboxError):
    """Report that a fixed Agent or entry proxy image is unavailable."""

    creation_failure = CreationFailureInfo("legacy", CreationResourceState.UNCHANGED)


class DockerUnavailable(SandboxError):
    """Report that the Docker runtime cannot serve the request."""


class SandboxResourceConflict(SandboxError):
    """Report a conflict with a generated sandbox resource name."""

    creation_failure = CreationFailureInfo("legacy", CreationResourceState.ROLLED_BACK)


class SandboxCreateFailed(SandboxError):
    """Report a sandbox creation failure after successful rollback."""

    creation_failure = CreationFailureInfo("legacy", CreationResourceState.ROLLED_BACK)


class SandboxCleanupFailed(SandboxError):
    """Report a sandbox creation failure with incomplete cleanup."""

    def __init__(self, sandbox_id: str) -> None:
        """Store the sandbox ID needed to locate managed leftovers."""
        super().__init__("sandbox cleanup failed")
        self.sandbox_id = sandbox_id


class SandboxNotFound(SandboxError):
    """Report that no owned sandbox exists for the requested ID."""


class SandboxQueryFailed(SandboxError):
    """Report an ambiguous or malformed managed Docker state."""


class SandboxPendingInspectionConflict(SandboxError):
    """Reject inspection of a record whose initial management state is not pending."""


class SandboxPendingInspectionUnavailable(SandboxError):
    """Report that the Runtime could not provide a reliable pending inventory."""


class SandboxEndpointUnavailable(SandboxError):
    """Report an existing sandbox whose dedicated entry cannot be verified."""


class SandboxNotReady(SandboxError):
    """Report runtime health that does not yet allow an active Agent link check."""


class SandboxPauseConflict(SandboxError):
    """Reject freezing an ineligible instance or an unsafe runtime inventory."""


class SandboxResumeConflict(SandboxError):
    """Reject thawing an ineligible instance or an unsafe runtime inventory."""


class SandboxPauseFailed(SandboxError):
    """Report incomplete or uncertain freezing without claiming rollback."""


class SandboxResumeFailed(SandboxError):
    """Report incomplete or uncertain thawing without claiming rollback."""


class SandboxAgentUnavailable(SandboxError):
    """Report an unsafe target or unsuccessful bounded Agent health request."""


class SandboxReadinessTimeout(SandboxError):
    """Report expiration of the complete instance readiness check's API deadline."""


class SandboxDeleteConflict(SandboxError):
    """Report ambiguous or conflicting ownership of deletion candidates."""


class SandboxDeleteFailed(SandboxError):
    """Report incomplete sandbox deletion that can converge through a retry."""

    def __init__(self, sandbox_id: str) -> None:
        """Store the public ID needed to rediscover and retry remaining resources."""
        super().__init__("sandbox deletion was incomplete")
        self.sandbox_id = sandbox_id


class SandboxMetadataUnavailable(SandboxError):
    """Report storage failure, including an affected public ID when one is known."""

    def __init__(self, sandbox_id: str | None = None) -> None:
        """Keep storage details private while identifying the affected instance."""
        super().__init__("sandbox lifecycle metadata is unavailable")
        self.sandbox_id = sandbox_id


class SandboxMetadataConflict(SandboxError):
    """Reject conflicting lifecycle identity or an occupied sandbox metadata ID."""

    def __init__(self, sandbox_id: str) -> None:
        """Identify the instance whose metadata cannot safely be used."""
        super().__init__("sandbox lifecycle metadata conflict")
        self.sandbox_id = sandbox_id


class SandboxRenewConflict(SandboxError):
    """Reject an unmanaged, ineligible or concurrently changed renewal target."""

    def __init__(self, sandbox_id: str) -> None:
        """Identify the rejected renewal without exposing persistence or runtime details."""
        super().__init__("sandbox renewal conflict")
        self.sandbox_id = sandbox_id


class SandboxMetadataCleanupFailed(SandboxError):
    """Report incomplete metadata cleanup after runtime rollback or deletion."""

    def __init__(self, sandbox_id: str) -> None:
        """Retain the diagnostic ID needed to inspect and retry partial completion."""
        super().__init__("sandbox lifecycle metadata cleanup failed")
        self.sandbox_id = sandbox_id


class SandboxCreateUncertain(SandboxError):
    """Report an uncertain runtime creation outcome whose metadata is retained."""

    def __init__(self, sandbox_id: str) -> None:
        """Expose the sandbox ID for reconciliation without leaking backend details."""
        super().__init__("sandbox creation outcome is uncertain")
        self.sandbox_id = sandbox_id


class SandboxEndpointAuthRequired(SandboxError):
    """Refuse delivery of an old unauthenticated execution entry without modifying it."""


class SandboxEndpointAuthUnavailable(SandboxError):
    """Refuse credential delivery when the current protected entry cannot be verified."""


class WorkspaceError(SandboxError):
    """Report a stable independent-workspace failure with optional diagnostic identity."""

    def __init__(self, workspace_id: str | None = None) -> None:
        """Preserve the server-generated workspace identity without backend details."""
        super().__init__("workspace operation failed")
        self.workspace_id = workspace_id


class WorkspaceNotFound(WorkspaceError):
    """Report an invalid or unknown workspace identifier."""


class WorkspaceConflict(WorkspaceError):
    """Reject occupied, incompatible or conflicting workspace identity and state."""


class WorkspaceUnavailable(WorkspaceError):
    """Report unavailable metadata or an unverified independent volume."""


class WorkspaceListUnavailable(SandboxError):
    """Report unavailable workspace collection metadata without exposing storage details."""


class WorkspaceListTimeout(SandboxError):
    """Report expiration of the read-only workspace collection deadline."""


class WorkspaceOperationFailed(WorkspaceError):
    """Retain an uncertain workspace operation for identity-guarded diagnosis and retry."""


class WorkspaceDeleteProtected(WorkspaceConflict):
    """Require independent workspace deletion rather than sandbox delete_workspace=true."""


class SandboxListUnavailable(SandboxError):
    """Report unavailable management listing without exposing storage or record identities."""


class SandboxListTimeout(SandboxError):
    """Report expiration of the read-only management listing deadline."""


class SandboxServiceUnsupported(SandboxError):
    """Require rebuilding an instance whose proxy lacks controlled service forwarding."""


class SandboxServiceEndpointTimeout(SandboxError):
    """Report exhaustion of the read-only service connection lookup deadline."""
