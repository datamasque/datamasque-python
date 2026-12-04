from datamasque.client.base import FileOrContent, UploadFile
from datamasque.client.bundles import BundleClient
from datamasque.client.connections import ConnectionClient
from datamasque.client.discovery import DiscoveryClient
from datamasque.client.discovery_config_libraries import DiscoveryConfigLibraryClient
from datamasque.client.discovery_configs import DiscoveryConfigClient
from datamasque.client.files import FileClient
from datamasque.client.git import GitClient
from datamasque.client.instance_secret import InstanceSecretClient
from datamasque.client.license import LicenseClient
from datamasque.client.projects import ProjectClient
from datamasque.client.remote_providers import RemoteProviderClient
from datamasque.client.resources import ResourceClient
from datamasque.client.rg_configs import RGConfigClient
from datamasque.client.ruleset_libraries import RulesetLibraryClient
from datamasque.client.rulesets import RulesetClient
from datamasque.client.runs import RunClient
from datamasque.client.settings import SettingsClient
from datamasque.client.table_references import TableReferenceClient
from datamasque.client.unstructured_discovery import UnstructuredDiscoveryClient
from datamasque.client.users import UserClient

__all__ = ["DataMasqueClient", "FileOrContent", "UploadFile"]


class DataMasqueClient(
    LicenseClient,
    ProjectClient,
    ResourceClient,
    ConnectionClient,
    RulesetClient,
    RulesetLibraryClient,
    FileClient,
    BundleClient,
    RunClient,
    DiscoveryClient,
    UnstructuredDiscoveryClient,
    DiscoveryConfigClient,
    DiscoveryConfigLibraryClient,
    GitClient,
    TableReferenceClient,
    RGConfigClient,
    RemoteProviderClient,
    UserClient,
    SettingsClient,
    InstanceSecretClient,
):
    """
    Client for a DataMasque server instance.

    Example usage:

    .. code-block:: python

        from datamasque.client import DataMasqueClient
        from datamasque.client.models.dm_instance import DataMasqueInstanceConfig

        config = DataMasqueInstanceConfig(
            base_url="https://datamasque.example.com",
            username="api_user",
            password="api_password",
        )
        client = DataMasqueClient(config)
        client.authenticate()

        for connection in client.list_connections():
            print(connection.name)

    Authentication is performed on the first request if `authenticate()` is not called explicitly,
    and is automatically retried once on a 401 response.
    """
