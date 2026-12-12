from datetime import datetime, timedelta, timezone

from azure.core.credentials import AccessToken, TokenCredential


class FakeCredential(TokenCredential):
    def get_token(self, *args, **kwargs) -> AccessToken:
        return AccessToken(
            "fake_token", int((datetime.now(timezone.utc) + timedelta(days=1)).timestamp())
        )


def test_get_storage_options_fsspec():
    from deltalake2db.azure_helper import get_storage_options_fsspec

    opt = get_storage_options_fsspec({"chain": "managed_identity"})
    assert opt["exclude_powershell_credential"]
    assert not opt["exclude_managed_identity_credential"]
    assert opt["exclude_cli_credential"]


def test_get_storage_options_object_store():
    from deltalake2db.azure_helper import get_storage_options_object_store

    opts = [{"chain": "default"}, {"anon": False}]
    for o in opts:
        new_path, creds = get_storage_options_object_store(
            "az://accountnamethatslong.blob.core.windows.net/testlakedb/td/delta/fake",
            o,
            get_credential=lambda x: FakeCredential(),
        )
        assert isinstance(new_path, str)
        assert creds is not None
        assert ".blob.core" not in new_path
        assert ".dfs.core" not in new_path
        assert new_path == "az://testlakedb/td/delta/fake"
        assert creds["token"] == "fake_token"
        assert creds["account_name"] == "accountnamethatslong"
        new_path, creds = get_storage_options_object_store(
            "abfss://accountnamethatslong.dfs.core.windows.net/testlakedb/td/delta/fake",
            o,
            get_credential=lambda x: FakeCredential(),
        )
        assert isinstance(new_path, str)
        assert creds is not None
        assert ".blob.core" not in new_path
        assert ".dfs.core" not in new_path
        assert new_path == "abfss://testlakedb/td/delta/fake"
        assert creds["token"] == "fake_token"
        assert creds["account_name"] == "accountnamethatslong"
