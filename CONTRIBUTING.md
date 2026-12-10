# Contributing

Thanks for your interest in improving this demo! It accompanies the Datadog blog post "Design durable AI agents that survive retries and failures," so contributions should keep it aligned with the patterns that post describes.

## Reporting issues

Open an issue with the scenario you ran, what you expected, and what happened. For security issues, follow [SECURITY.md](SECURITY.md) instead.

## Making changes

1. Fork the repository and create a branch.
2. Keep the core demo free of third-party dependencies. It should run with only the Python standard library.
3. Add or update a test in `tests/` for any behavior change.
4. Run the checks before opening a pull request:

   ```bash
   python3 -m unittest discover -s tests
   python3 -m durable_agents all
   ```

5. If you add or upgrade a dependency, install the optional requirements and update the third-party license list:

   ```bash
   pip install -r requirements-temporal.txt -r requirements-tracing.txt
   python tools/check_licenses.py --write
   ```

6. Open a pull request that describes the change and how you tested it.

All contributions are licensed under the Apache-2.0 License.
