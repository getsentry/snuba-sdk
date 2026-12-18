How to contribute to the Snuba SnQL SDK
==========================================

``snuba-sdk`` is a Python package managed with `uv <https://docs.astral.sh/uv/>`_.
It supports Python 3.13 and later. ``.python-version`` selects the interpreter
that ``uv`` uses for development.

Community
--------------

The public-facing channels for support and development of Sentry SDKs can be found on `Discord <https://discord.gg/Ww9hbqr>`_.

Running tests and linters
----------------------------

Install ``uv``, then run ``make install-dev`` to create ``.venv`` from
``uv.lock``. Run ``make`` or ``make help`` to list the other commands.

- ``make tests`` runs ``pytest``.
- ``make lint`` runs ``ruff check``, ``ruff format --check``, and ``ty check``.
- ``make check-package`` builds the wheel, installs it in a clean environment, and checks its files, metadata, and version bumping.
- ``make format`` sorts imports and formats the code with Ruff.
- ``make setup-git`` installs the ``prek`` hooks from ``.pre-commit-config.yaml``.

Pass ``pytest`` arguments through ``uv``, for example
``uv run --locked pytest tests/test_query.py``.

Releasing a new version
----------------------------

We use `craft <https://github.com/getsentry/craft#python-package-index-pypi>`_ under the
hood to release new versions.

1. Run the `releases` workflow in Github and input the new version you want to release
2. This creates a PR in the `publish <https://github.com/getsentry/publish>`_ repo, under the issues tab
3. Wait for the PR to have the `accepted` label added to it (this should be done automatically)
4. Once that's done, craft publishes the new version to PyPI

After this the release should be available for Sentry and also external sources.
