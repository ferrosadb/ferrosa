#!/usr/bin/env bash
# Every command shown in reference.adoc, in page order.
# scripts/docs/README.md describes the format.

# tag::terminal[]
export PATH="$HOME/.ferrosa/bin:$PATH"
# end::terminal[]

# tag::edit[]
cp ~/.ferrosa/config/ferrosa.toml ~/.ferrosa/config/ferrosa.toml.before
sed 's/127.0.0.1:8080/127.0.0.1:8081/' ~/.ferrosa/config/ferrosa.toml.before > ~/.ferrosa/config/ferrosa.toml
# end::edit[]

# tag::restart-linux[]
systemctl --user restart ferrosa.service
# end::restart-linux[]

# tag::restart-macos[]
launchctl kickstart -k "gui/$(id -u)/com.ferrosadb.ferrosa"
# end::restart-macos[]

# tag::ready[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::ready[]

# tag::sparql[]
curl -fsS -u ferrosa_admin -w '\n' -G http://127.0.0.1:8081/sparql \
  --data-urlencode 'query=ASK { <http://example.org/ana> ?property ?value }'
# end::sparql[]

# tag::login[]
export FERROSA_CTL_USERNAME=ferrosa_admin
export FERROSA_CTL_PASSWORD=ferrosa_admin
ferrosa-ctl topology
# end::login[]

# tag::help[]
ferrosa-ctl snapshot create --help
# end::help[]

# tag::metrics[]
curl -fsS http://127.0.0.1:9090/metrics > ferrosa-metrics.txt
grep '^ferrosa_up' ferrosa-metrics.txt
# end::metrics[]
