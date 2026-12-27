# Gantry

Gantry checks that apps running on Kubernetes still work after an update. You choose what each app needs to do, from opening a page to keeping a live conversation going.

1. Before an update, Gantry can open a browser window and check that the app works.
2. After the update, Gantry runs your checks against the new version and reports which ones passed.
3. If your update tools bring back the previous version, Gantry checks that it works again.

## Features

- Separate checks for each app
- Checks for visible buttons, expected replies and live connections
- Checks that people stay signed in and keep receiving messages without refreshing the page
- A record of the latest update and the last version that passed
- Optional checks that the exact version you chose is the one running

## Quick Start

With Helm installed, try the example below from the root of this repository. It shows how an app would be set up without installing anything on Kubernetes.

```bash
# Load the shared update checks
helm dependency build charts/application

# Show the settings for an example app
helm template example charts/application \
  -f examples/third-service.yaml \
  --set image=example.org/demo:v1
```

## Documentation

Read the [Gantry guide](https://jr200-labs.github.io/gantry/) or see [setup and maintenance](MAINTENANCE.md).

## Contributing

Contributions are welcome! See the [development guide](MAINTENANCE.md#development) for how to run the tests.

## License

This project is licensed under the [MIT License](LICENSE).

## References

1. [Kubernetes](https://kubernetes.io/docs/concepts/overview/)
2. [Helm chart tests](https://helm.sh/docs/topics/chart_tests/)
3. [How Flux manages Helm releases](https://fluxcd.io/flux/components/helm/helmreleases/)
