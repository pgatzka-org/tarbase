# Tarbase

Tarbase is a Spring Boot service that keeps a copy of the public Escape from Tarkov
game data from [json.tarkov.dev](https://json.tarkov.dev) and serves it to other
servers over a REST API.

## Documentation

Requirements, architecture, decisions, verification reports, operations and
how-to guides live in the Confluence space
[Tarbase](https://pgatzka.atlassian.net/wiki/spaces/Tarbase). This README does
not repeat them.

## Layout

The project is a Maven multi-module build. The parent `pom.xml` lists the
modules; today there is one, `data-server`, which contains the whole service.
The folder `verification` holds the scripts that were used to check the service
against the upstream data.

## Build

```bash
mvn -B verify
```

The Java version the build needs is set as `java.version` in `pom.xml`.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
