import json
from collections.abc import Callable
from typing import Any

import pytest

from hyperscale.tasks.secrets import load_secrets

ARN_A = "arn:aws:secretsmanager:eu-west-2:111111111111:secret:db-AbCdEf"
ARN_B = "arn:aws:secretsmanager:eu-west-2:111111111111:secret:key-GhIjKl"


class FakeSecretsManager:
    def __init__(self, secrets: dict[str, str]) -> None:
        self.secrets = secrets
        self.calls: list[str] = []

    def get_secret_value(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs["SecretId"])
        return {"SecretString": self.secrets[kwargs["SecretId"]]}


class FakeSSM:
    """Answers GetParameters as SSM does when asked by ARN: ``Name`` is the
    parameter's name, ``ARN`` its ARN, and unknown ARNs come back in
    ``InvalidParameters`` as given."""

    def __init__(self, parameters: dict[str, str]) -> None:
        self.parameters = parameters
        self.calls: list[list[str]] = []

    def get_parameters(self, **kwargs: Any) -> dict[str, Any]:
        names: list[str] = kwargs["Names"]
        assert kwargs["WithDecryption"] is True
        assert 1 <= len(names) <= 10
        self.calls.append(names)
        found = [n for n in names if n in self.parameters]
        return {
            "Parameters": [
                {
                    "Name": "/" + n.split(":parameter/", 1)[1],
                    "ARN": n,
                    "Type": "SecureString",
                    "Value": self.parameters[n],
                }
                for n in found
            ],
            "InvalidParameters": [n for n in names if n not in self.parameters],
        }


def clients(
    sm: FakeSecretsManager | None = None, ssm: FakeSSM | None = None
) -> Callable[[str], Any]:
    """A client factory that fails on any service the test did not give."""

    def factory(service: str) -> Any:
        client = {"secretsmanager": sm, "ssm": ssm}[service]
        if client is None:
            raise AssertionError(f"unexpected {service} client")
        return client

    return factory


def _ssm_arn(name: str) -> str:
    return (
        "arn:aws:ssm:eu-west-2:111111111111:parameter/hyperscale/tenants/t-preview/"
        + name
    )


def _map(entries: dict[str, dict[str, str | None]]) -> str:
    return json.dumps(entries)


def test_sets_fields_from_json_secret() -> None:
    fake = FakeSecretsManager({ARN_A: json.dumps({"password": "pw", "user": "u"})})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({ARN_A: {"DB_PASSWORD": "password"}})}
    assert load_secrets(environ, clients(sm=fake)) == ["DB_PASSWORD"]
    assert environ["DB_PASSWORD"] == "pw"


def test_null_field_uses_whole_secret_string() -> None:
    fake = FakeSecretsManager({ARN_B: "raw-key-value"})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({ARN_B: {"API_KEY": None}})}
    load_secrets(environ, clients(sm=fake))
    assert environ["API_KEY"] == "raw-key-value"


def test_fetches_each_arn_once() -> None:
    fake = FakeSecretsManager({ARN_A: json.dumps({"password": "pw", "user": "u"})})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {ARN_A: {"DB_PASSWORD": "password", "DB_USER": "user"}}
        )
    }
    assert load_secrets(environ, clients(sm=fake)) == ["DB_PASSWORD", "DB_USER"]
    assert fake.calls == [ARN_A]
    assert environ["DB_USER"] == "u"


def test_missing_field_raises_with_name_not_value() -> None:
    fake = FakeSecretsManager({ARN_A: json.dumps({"user": "sensitive-user"})})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({ARN_A: {"DB_PASSWORD": "password"}})}
    with pytest.raises(KeyError) as excinfo:
        load_secrets(environ, clients(sm=fake))
    message = str(excinfo.value)
    assert "DB_PASSWORD" in message
    assert "password" in message
    assert "sensitive-user" not in message
    assert "DB_PASSWORD" not in environ


def test_non_object_secret_with_field_raises_without_content() -> None:
    fake = FakeSecretsManager({ARN_A: "plain-secret-text"})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({ARN_A: {"DB_PASSWORD": "password"}})}
    with pytest.raises(ValueError, match="DB_PASSWORD") as excinfo:
        load_secrets(environ, clients(sm=fake))
    assert "plain-secret-text" not in str(excinfo.value)


def test_absent_map_is_a_no_op() -> None:
    fake = FakeSecretsManager({})
    environ: dict[str, str] = {}
    assert load_secrets(environ, clients(sm=fake)) == []
    assert environ == {}
    assert fake.calls == []


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[]",
        f'{{"{ARN_A}": "X"}}',
        f'{{"{ARN_A}": ["X"]}}',
        f'{{"{ARN_A}": {{"X": 1}}}}',
        f'{{"{ARN_A}": {{"X": ["f"]}}}}',
    ],
)
def test_malformed_map_raises_value_error(raw: str) -> None:
    with pytest.raises(ValueError, match="HYPERSCALE_SECRETS_MAP"):
        load_secrets({"HYPERSCALE_SECRETS_MAP": raw}, clients())


def test_two_arns_set_their_own_variables() -> None:
    fake = FakeSecretsManager(
        {ARN_A: json.dumps({"password": "pw"}), ARN_B: "raw-key-value"}
    )
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {ARN_A: {"DB_PASSWORD": "password"}, ARN_B: {"API_KEY": None}}
        )
    }
    assert load_secrets(environ, clients(sm=fake)) == ["DB_PASSWORD", "API_KEY"]
    assert fake.calls == [ARN_A, ARN_B]
    assert environ["DB_PASSWORD"] == "pw"
    assert environ["API_KEY"] == "raw-key-value"


def test_variable_under_two_arns_raises_before_fetching() -> None:
    fake = FakeSecretsManager({})
    raw = _map({ARN_A: {"DB_PASSWORD": "password"}, ARN_B: {"DB_PASSWORD": None}})
    with pytest.raises(ValueError, match="DB_PASSWORD") as excinfo:
        load_secrets({"HYPERSCALE_SECRETS_MAP": raw}, clients(sm=fake))
    assert "HYPERSCALE_SECRETS_MAP" in str(excinfo.value)
    assert fake.calls == []


SSM_KEY = _ssm_arn("secret-key")
SSM_DB = _ssm_arn("db-password")


def test_ssm_parameter_sets_whole_value() -> None:
    fake = FakeSSM({SSM_KEY: "sk", SSM_DB: "pw"})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {SSM_KEY: {"SECRET_KEY": None}, SSM_DB: {"DB_PASSWORD": None}}
        )
    }
    assert load_secrets(environ, clients(ssm=fake)) == ["SECRET_KEY", "DB_PASSWORD"]
    assert fake.calls == [[SSM_KEY, SSM_DB]]
    assert environ["SECRET_KEY"] == "sk"
    assert environ["DB_PASSWORD"] == "pw"


def test_ssm_parameter_may_set_several_variables() -> None:
    fake = FakeSSM({SSM_KEY: "sk"})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map({SSM_KEY: {"SECRET_KEY": None, "OTHER": None}})
    }
    assert load_secrets(environ, clients(ssm=fake)) == ["SECRET_KEY", "OTHER"]
    assert fake.calls == [[SSM_KEY]]
    assert environ["OTHER"] == "sk"


def test_ssm_fetches_at_most_ten_per_call() -> None:
    arns = [_ssm_arn(f"p{i}") for i in range(23)]
    fake = FakeSSM({arn: f"v{i}" for i, arn in enumerate(arns)})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {arn: {f"V{i}": None} for i, arn in enumerate(arns)}
        )
    }
    assert load_secrets(environ, clients(ssm=fake)) == [f"V{i}" for i in range(23)]
    assert fake.calls == [arns[0:10], arns[10:20], arns[20:23]]
    assert environ["V22"] == "v22"


def test_mixed_map_uses_both_services_in_map_order() -> None:
    sm = FakeSecretsManager({ARN_A: json.dumps({"password": "pw"})})
    ssm = FakeSSM({SSM_KEY: "sk"})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {SSM_KEY: {"SECRET_KEY": None}, ARN_A: {"DB_PASSWORD": "password"}}
        )
    }
    assert load_secrets(environ, clients(sm=sm, ssm=ssm)) == [
        "SECRET_KEY",
        "DB_PASSWORD",
    ]
    assert environ["SECRET_KEY"] == "sk"
    assert environ["DB_PASSWORD"] == "pw"


def test_secrets_manager_only_map_makes_no_ssm_client() -> None:
    fake = FakeSecretsManager({ARN_B: "raw"})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({ARN_B: {"API_KEY": None}})}
    assert load_secrets(environ, clients(sm=fake)) == ["API_KEY"]


def test_missing_ssm_parameter_raises_naming_it_and_sets_nothing() -> None:
    fake = FakeSSM({SSM_KEY: "sensitive-value"})
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {SSM_KEY: {"SECRET_KEY": None}, SSM_DB: {"DB_PASSWORD": None}}
        )
    }
    with pytest.raises(KeyError) as excinfo:
        load_secrets(environ, clients(ssm=fake))
    message = str(excinfo.value)
    assert SSM_DB in message
    assert "DB_PASSWORD" in message
    assert "sensitive-value" not in message
    assert "SECRET_KEY" not in environ
    assert "DB_PASSWORD" not in environ


def test_ssm_parameter_with_json_field_raises_before_fetching() -> None:
    raw = _map({SSM_KEY: {"SECRET_KEY": "secret_key"}})
    with pytest.raises(ValueError, match="SECRET_KEY") as excinfo:
        load_secrets({"HYPERSCALE_SECRETS_MAP": raw}, clients())
    message = str(excinfo.value)
    assert "HYPERSCALE_SECRETS_MAP" in message
    assert "SSM" in message


@pytest.mark.parametrize(
    "key",
    [
        "my-secret-name",
        "arn:aws:s3:::bucket/key",
        "arn:aws:ssm:eu-west-2:111111111111:document/x",
        "arn:aws:secretsmanager",
    ],
)
def test_key_that_is_not_a_secret_or_parameter_arn_raises(key: str) -> None:
    raw = _map({key: {"X": None}})
    with pytest.raises(ValueError, match="HYPERSCALE_SECRETS_MAP") as excinfo:
        load_secrets({"HYPERSCALE_SECRETS_MAP": raw}, clients())
    assert key in str(excinfo.value)


def test_ssm_arn_in_another_partition_is_accepted() -> None:
    arn = "arn:aws-cn:ssm:cn-north-1:111111111111:parameter/x"
    fake = FakeSSM({arn: "v"})
    environ = {"HYPERSCALE_SECRETS_MAP": _map({arn: {"X": None}})}
    assert load_secrets(environ, clients(ssm=fake)) == ["X"]


def test_every_missing_ssm_parameter_is_named() -> None:
    other = _ssm_arn("stripe-secret-key")
    environ = {
        "HYPERSCALE_SECRETS_MAP": _map(
            {SSM_KEY: {"SECRET_KEY": None}, other: {"STRIPE_SECRET_KEY": None}}
        )
    }
    with pytest.raises(KeyError) as excinfo:
        load_secrets(environ, clients(ssm=FakeSSM({})))
    message = str(excinfo.value)
    assert SSM_KEY in message and "SECRET_KEY" in message
    assert other in message and "STRIPE_SECRET_KEY" in message
