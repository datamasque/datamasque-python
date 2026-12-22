=================
datamasque-python
=================

Official Python client for the `DataMasque <https://datamasque.com/>`_ platform.

DataMasque is a data masking platform that replaces sensitive data with realistic but non-production values,
so teams can use production-shaped data in non-production environments without exposing PII.
This package is a thin Python wrapper around the DataMasque server's HTTP API,
covering connection management, ruleset and ruleset-library CRUD,
masking run lifecycle, discovery results, user administration, and license management.

Installation
============

.. code-block:: console

    pip install datamasque-python

This installs the client for the newest DataMasque release.
To install the client for your DataMasque server, see `Compatibility`_.

Python 3.9 or newer is required.

Compatibility
=============

From version ``3.27.1.0``,
a release of ``datamasque-python`` has the version number of the DataMasque release it supports.
Install the version of your DataMasque server.
For DataMasque 3.27.1.0:

.. code-block:: console

    pip install "datamasque-python==3.27.1.0.*"

A fix to the client between DataMasque releases adds a fifth part to the version, such as ``3.27.1.0.1``.
The ``.*`` at the end of the specifier accepts those fixes,
and does not accept the client of a later DataMasque release, such as ``3.27.1.1`` or ``3.27.2.0``.

Each release supports its own DataMasque version only.
When you upgrade DataMasque, upgrade ``datamasque-python`` to the same version.
Read the "Breaking changes" headings in the `history <https://datamasque-python.readthedocs.io/en/latest/history.html>`_
for the versions between your old one and your new one before you upgrade.

Versions ``1.x`` are for the DataMasque releases before 3.27.1.0,
and an entry in the history gives the server version that a release requires when it needs a newer one.
A version specifier such as ``<2`` or ``~=1.10`` keeps a project on ``1.x`` and gives no error.
Change it when you upgrade DataMasque to 3.27.1.0 or later.
The ``1.x`` entries of the history have no "Breaking changes" headings,
so read each entry between your version and ``3.27.1.0`` in full.

Quickstart
==========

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

Authentication is performed on the first request if ``authenticate()`` is not called explicitly,
and is automatically retried once on a 401 response.
``client.healthcheck()`` is available as a lightweight readiness probe that does not consume credentials.

For a DataMasque instance hosted on Snowpark Container Services (SPCS)
(a ``*.snowflakecomputing.app`` ``base_url``),
pass a Snowflake Programmatic Access Token as ``spcs_pat`` on ``DataMasqueInstanceConfig``.
See the `usage docs <https://datamasque-python.readthedocs.io/en/latest/usage.html>`_ for details.

Error handling
==============

All methods raise subclasses of ``DataMasqueException`` on failure:

- ``DataMasqueApiError`` —
  the server responded with a non-2xx status (excluding 502).
  The triggering ``Response`` is available on the ``.response`` attribute.
- ``DataMasqueNotReadyError`` —
  the server responded with 502,
  typically because it is still starting up.
- ``DataMasqueTransportError`` —
  the request failed before any response was received
  (connection refused, timeout, DNS failure, SSL handshake failure, etc.).
- ``FailedToStartError`` / ``InvalidRulesetError`` / ``InvalidLibraryError`` —
  raised by ``start_masking_run`` when the server rejects the run.
- ``DataMasqueUserError`` —
  raised by user-management methods when the input is invalid.

Documentation
=============

- All classes and functions have docstrings and type hints.
- Compiled docs are hosted at `Read the Docs: datamasque-python <https://datamasque-python.readthedocs.io/>`_.
- Documentation for the DataMasque product, including a full API reference,
  can be found on the `DataMasque portal <https://portal.datamasque.com/portal/documentation/>`_.

Contributing
============

See `CONTRIBUTING.rst <CONTRIBUTING.rst>`_ for development setup, testing, and the pull request flow.

License
=======

Apache License 2.0.
See `LICENSE <LICENSE>`_.
