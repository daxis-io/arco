# ADR-028: GCP Workload Identity Federation for CI Authentication

**Status**: Superseded

> **Superseded (2026-11-29).** The public repository no longer runs credentialed CI. The
> `iam-smoke` job this ADR targeted, and every other lane that needed cloud credentials, moved
> to the private operations repository; public workflows read no cloud secrets and request no
> cloud OIDC tokens. This ADR is kept as design history. Operators who run Arco's live tests
> against their own infrastructure should apply the same principle: short-lived federated
> credentials instead of static keys.

## Context

GitHub Actions currently authenticates to GCP using a long-lived JSON service account key stored as `GCP_SA_KEY_API` in repository secrets. This approach has security concerns:

1. **Key rotation burden**: Manual key rotation required
2. **Blast radius**: Compromised key grants persistent access until revoked
3. **Secret sprawl**: Keys must be stored in GitHub Secrets
4. **Audit complexity**: Harder to trace access back to specific workflows

## Decision

Migrate GitHub Actions GCP authentication from static service account keys to Workload Identity Federation (WIF) using OpenID Connect (OIDC).

### Implementation

The proposed implementation would create a workload identity pool and an OIDC provider
restricted to the repository owner, allow that pool to impersonate a dedicated CI service
account, switch the `iam-smoke` job to OIDC (`id-token: write`) with the provider and service
account names held in repository variables, and then remove the static key. It was not completed
in this repository: the `iam-smoke` job still authenticated with the static key when it moved to
the private operations repository.

## Consequences

### Benefits

- **No static credentials**: Authentication happens via short-lived OIDC tokens
- **Automatic rotation**: Tokens expire in 5 minutes
- **Fine-grained access**: Attribute conditions restrict which repos/branches can authenticate
- **Better audit trail**: GCP logs show the specific workflow run that authenticated

### Trade-offs

- **GCP setup required**: One-time Workload Identity Pool configuration
- **Propagation delay**: New pools/providers need ~5 minutes before first use
- **Token lifetime**: Maximum 10 minutes for ID tokens

### Security Considerations

- Use `repository_owner_id` instead of `repository_owner` for stronger security (prevents org name squatting)
- For production deployments, add branch restrictions: `assertion.ref == 'refs/heads/main'`
- Use GitHub Environments with protection rules for additional security gates

## References

- [GitHub: Configuring OIDC in GCP](https://docs.github.com/en/actions/security-for-github-actions/security-hardening-your-deployments/configuring-openid-connect-in-google-cloud-platform)
- [GCP: Workload Identity Federation](https://cloud.google.com/iam/docs/workload-identity-federation-with-deployment-pipelines)
- [google-github-actions/auth](https://github.com/google-github-actions/auth)
