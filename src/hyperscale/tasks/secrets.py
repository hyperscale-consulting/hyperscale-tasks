"""Fetch secret environment variables from Secrets Manager and SSM.

Runs before ``django.setup()``, so this module imports no Django.
"""

import json
from collections.abc import Callable
from collections.abc import MutableMapping
from typing import Any
from typing import cast
from typing import Literal

import boto3

MAP_VAR = "HYPERSCALE_SECRETS_MAP"

# GetParameters takes at most this many names in one call.
SSM_BATCH = 10

type Service = Literal["secretsmanager", "ssm"]


def _client(service: Service) -> Any:
    """The one place a boto3 client is made."""
    if service == "ssm":
        return boto3.client("ssm")  # pyright: ignore[reportUnknownMemberType]
    return boto3.client("secretsmanager")  # pyright: ignore[reportUnknownMemberType]


def _service(arn: str) -> Service:
    """The service that holds ``arn``: a Secrets Manager secret or an SSM parameter."""
    parts = arn.split(":", 5)
    if len(parts) == 6 and parts[0] == "arn":
        service, resource = parts[2], parts[5]
        if service == "secretsmanager" and resource.startswith("secret:"):
            return "secretsmanager"
        if service == "ssm" and resource.startswith("parameter/"):
            return "ssm"
    raise ValueError(
        f"{MAP_VAR} key {arn} is not a Secrets Manager secret ARN or an SSM "
        "parameter ARN"
    )


def _parse_map(raw: str) -> dict[str, tuple[str, str | None]]:
    """Parse ``{"<arn>": {"<ENV NAME>": "<json key>" | null}}``.

    Each ARN names a Secrets Manager secret or an SSM parameter. Returns
    ``{name: (arn, field)}`` in map order. A name may appear under only one
    ARN, and an SSM parameter's field must be null.
    """
    try:
        data: Any = json.loads(raw)
    except ValueError:
        raise ValueError(f"{MAP_VAR} is not valid JSON") from None
    if not isinstance(data, dict):
        raise ValueError(f"{MAP_VAR} must be a JSON object")
    parsed: dict[str, tuple[str, str | None]] = {}
    for arn, entry in cast("dict[str, Any]", data).items():
        service = _service(arn)
        if not isinstance(entry, dict):
            raise ValueError(f"{MAP_VAR} entry for {arn} must be an object")
        for name, field in cast("dict[str, Any]", entry).items():
            if not (field is None or isinstance(field, str)):
                raise ValueError(
                    f"{MAP_VAR} field for {name} under {arn} must be a string or null"
                )
            if service == "ssm" and field is not None:
                raise ValueError(
                    f"{MAP_VAR} field for {name} under {arn} must be null: an SSM "
                    "parameter is used whole, not as JSON"
                )
            if name in parsed:
                raise ValueError(f"{MAP_VAR} lists {name} under more than one ARN")
            parsed[name] = (arn, field)
    return parsed


def _fetch_parameters(
    client: Any, arns: list[str], names_by_arn: dict[str, list[str]]
) -> dict[str, str]:
    """Fetch SSM parameters by ARN, decrypted, ``SSM_BATCH`` at a time.

    Raises KeyError naming every parameter SSM did not return (its
    ``InvalidParameters``), and the variables each was for.
    """
    values: dict[str, str] = {}
    for start in range(0, len(arns), SSM_BATCH):
        batch = arns[start : start + SSM_BATCH]
        response = client.get_parameters(Names=batch, WithDecryption=True)
        for parameter in response.get("Parameters", []):
            # Asked by ARN, SSM may answer with the plain name in Name.
            for key in (parameter.get("ARN"), parameter.get("Name")):
                if key in batch:
                    values[key] = parameter["Value"]
                    break
    missing = [
        f"{arn} (for {', '.join(names_by_arn[arn])})"
        for arn in arns
        if arn not in values
    ]
    if missing:
        raise KeyError(f"SSM parameters not found: {'; '.join(missing)}")
    return values


def load_secrets(
    environ: MutableMapping[str, str],
    client_factory: Callable[[Service], Any] = _client,
) -> list[str]:
    """Write each variable in HYPERSCALE_SECRETS_MAP into ``environ``.

    Each distinct ARN is fetched once: a secret with GetSecretValue, SSM
    parameters with GetParameters. A client is made only for a service the
    map uses. Nothing is written unless every variable resolves. Returns the
    names set, in map order. Error messages name variables, fields and ARNs,
    never secret values.
    """
    raw = environ.get(MAP_VAR)
    if not raw:
        return []
    mapping = _parse_map(raw)
    names_by_arn: dict[str, list[str]] = {}
    for name, (arn, _) in mapping.items():
        names_by_arn.setdefault(arn, []).append(name)
    ssm_arns = [arn for arn in names_by_arn if _service(arn) == "ssm"]
    fetched: dict[str, str] = {}
    if ssm_arns:
        fetched.update(_fetch_parameters(client_factory("ssm"), ssm_arns, names_by_arn))
    secretsmanager: Any = None
    resolved: dict[str, str] = {}
    for name, (arn, field) in mapping.items():
        if arn not in fetched:
            if secretsmanager is None:
                secretsmanager = client_factory("secretsmanager")
            fetched[arn] = secretsmanager.get_secret_value(SecretId=arn)["SecretString"]
        secret = fetched[arn]
        if field is None:
            resolved[name] = secret
            continue
        try:
            document: Any = json.loads(secret)
        except ValueError:
            document = None
        if not isinstance(document, dict):
            raise ValueError(f"Secret for {name} is not a JSON object")
        if field not in document:
            raise KeyError(f"{name}: field {field!r} not found in secret {arn}")
        resolved[name] = str(document[field])  # pyright: ignore[reportUnknownArgumentType]
    environ.update(resolved)
    return list(resolved)
