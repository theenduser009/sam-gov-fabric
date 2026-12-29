"""Verify Entra access tokens and exchange them for delegated Warehouse SQL tokens."""

import asyncio
import os
from urllib.parse import urlsplit
from uuid import UUID

import jwt
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken, TokenVerifier
from mcp.server.auth.settings import AuthSettings
from mcp.server.transport_security import TransportSecuritySettings
from msal import ConfidentialClientApplication


DELEGATED_SCOPE = "gold.read"
SQL_OBO_SCOPE = "https://database.windows.net//user_impersonation"


class EntraTokenVerifier(TokenVerifier):
    def __init__(self, tenant: str, app_id: str, client_id: str, resource: str):
        self.tenant = tenant
        self.app_id = app_id
        self.client_id = client_id
        self.resource = resource
        self.scope = f"api://{app_id}/{DELEGATED_SCOPE}"
        self.authority = f"https://login.microsoftonline.com/{tenant}"
        self.issuer = f"{self.authority}/v2.0"
        self.keys = jwt.PyJWKClient(f"{self.authority}/discovery/v2.0/keys", timeout=10)

    def _validate(self, token: str) -> AccessToken | None:
        try:
            key = self.keys.get_signing_key_from_jwt(token).key
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                audience=self.app_id,
                issuer=self.issuer,
                options={"require": ["exp", "oid", "tid", "azp", "scp", "ver"]},
            )
            subject = str(UUID(claims["oid"]))
        except (jwt.PyJWTError, TypeError, ValueError, AttributeError):
            return None
        if (
            claims["ver"] != "2.0"
            or claims["tid"] != self.tenant
            or claims["azp"] != self.client_id
            or not isinstance(claims["scp"], str)
            or DELEGATED_SCOPE not in claims["scp"].split()
        ):
            return None
        return AccessToken(
            token=token,
            client_id=self.client_id,
            scopes=[self.scope],
            expires_at=int(claims["exp"]),
            resource=self.resource,
            subject=subject,
        )

    async def verify_token(self, token: str) -> AccessToken | None:
        return await asyncio.to_thread(self._validate, token)


def remote_auth(tenant: str):
    resource = os.environ["GOLD_MCP_PUBLIC_URL"]
    url = urlsplit(resource)
    if not url.hostname or url.scheme != "https" or url.path != "/mcp" or any(
        (url.username, url.password, url.query, url.fragment)
    ):
        raise ValueError("GOLD_MCP_PUBLIC_URL must be an HTTPS endpoint ending in /mcp.")

    app_id = str(UUID(os.environ["GOLD_MCP_APP_ID"]))
    client_id = str(UUID(os.environ["GOLD_MCP_CLIENT_ID"]))
    verifier = EntraTokenVerifier(tenant, app_id, client_id, resource)
    app = ConfidentialClientApplication(
        app_id,
        authority=verifier.authority,
        client_credential=os.environ["GOLD_MCP_APP_SECRET"],
        timeout=10,
    )

    def get_sql_token() -> str:
        access = get_access_token()
        if access is None:
            raise PermissionError("A signed-in user is required for Warehouse access.")
        result = app.acquire_token_on_behalf_of(access.token, scopes=[SQL_OBO_SCOPE])
        if not result.get("access_token"):
            raise PermissionError("The delegated Warehouse sign-in could not be completed.")
        return result["access_token"]

    return get_sql_token, {
        "host": "0.0.0.0",
        "port": int(os.environ.get("GOLD_MCP_PORT", "8765")),
        "auth": AuthSettings(
            issuer_url=verifier.issuer,
            resource_server_url=resource,
            required_scopes=[verifier.scope],
        ),
        "token_verifier": verifier,
        "transport_security": TransportSecuritySettings(
            allowed_hosts=[url.netloc],
            allowed_origins=[f"https://{url.netloc}"],
        ),
    }
