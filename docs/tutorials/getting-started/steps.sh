#!/usr/bin/env bash
# Every command shown in getting-started.adoc, in page order.
# scripts/docs/README.md describes the format.

# tag::tools-linux[]
sudo apt-get update
sudo apt-get install -y curl postgresql-client
# end::tools-linux[]

# tag::tools-macos[]
brew install libpq
export PATH="$(brew --prefix libpq)/bin:$PATH"
brew install libev
# end::tools-macos[]

# tag::install[]
curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --service --no-password
# end::install[]

# tag::path[]
export PATH="$HOME/.ferrosa/bin:$PATH"
# end::path[]

# tag::ready[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::ready[]

# tag::status[]
printf 'ferrosa_admin\n' | ferrosa-ctl --username ferrosa_admin --password-stdin status
# end::status[]

# tag::cqlsh-install[]
curl -LsSf https://astral.sh/uv/install.sh | sh
~/.local/bin/uv venv --quiet --seed --python 3.14 ~/ferrosa-clients
source ~/ferrosa-clients/bin/activate
pip install --quiet --disable-pip-version-check cqlsh
# end::cqlsh-install[]

# tag::create[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
CREATE KEYSPACE shop
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE shop.orders (
  customer text,
  order_id int,
  item text,
  quantity int,
  PRIMARY KEY (customer, order_id)
);

INSERT INTO shop.orders (customer, order_id, item, quantity) VALUES ('ana', 1, 'lamp', 2);
INSERT INTO shop.orders (customer, order_id, item, quantity) VALUES ('ana', 2, 'desk', 1);
INSERT INTO shop.orders (customer, order_id, item, quantity) VALUES ('ben', 1, 'chair', 4);
CQL
# end::create[]

# tag::select[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
SELECT order_id, item, quantity FROM shop.orders WHERE customer = 'ana';
CQL
# end::select[]

# tag::if-not-exists[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
INSERT INTO shop.orders (customer, order_id, item, quantity)
  VALUES ('ana', 1, 'sofa', 9) IF NOT EXISTS;
CQL
# end::if-not-exists[]

# tag::psql[]
export PGPASSWORD=ferrosa_admin
psql -X -h 127.0.0.1 -U ferrosa_admin -d ferrosa <<'SQL'
INSERT INTO shop.orders (customer, order_id, item, quantity) VALUES ('ben', 2, 'shelf', 3);
SELECT customer, sum(quantity) AS items FROM shop.orders GROUP BY customer ORDER BY customer;
SQL
# end::psql[]

# tag::python[]
pip install --quiet --disable-pip-version-check cassandra-driver
cat > orders.py <<'PY'
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster

login = PlainTextAuthProvider(username="ferrosa_admin", password="ferrosa_admin")

with Cluster(["127.0.0.1"], port=9042, auth_provider=login) as cluster:
    session = cluster.connect("shop")
    insert = session.prepare(
        "INSERT INTO orders (customer, order_id, item, quantity) VALUES (?, ?, ?, ?)"
    )
    session.execute(insert, ("chloe", 1, "rug", 1))
    for row in session.execute("SELECT item, quantity FROM orders WHERE customer = 'chloe'"):
        print(row.item, row.quantity)
PY
python orders.py
# end::python[]

# tag::node[]
mkdir -p ~/ferrosa-node
cd ~/ferrosa-node
npm init -y > /dev/null
npm install --silent cassandra-driver
cat > orders.js <<'JS'
const cassandra = require("cassandra-driver");

const client = new cassandra.Client({
  contactPoints: ["127.0.0.1:9042"],
  localDataCenter: "datacenter1",
  credentials: { username: "ferrosa_admin", password: "ferrosa_admin" },
  keyspace: "shop",
});

async function main() {
  const query = "SELECT item, quantity FROM orders WHERE customer = ? AND order_id = ?";
  const result = await client.execute(query, ["ana", 1], { prepare: true });
  const order = result.first();
  console.log(order.item, order.quantity);
  await client.shutdown();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
JS
node orders.js
cd ~
# end::node[]

# tag::files[]
ls ~/.ferrosa
# end::files[]

# tag::restart-linux[]
systemctl --user restart ferrosa.service
# end::restart-linux[]

# tag::restart-macos[]
launchctl kickstart -k "gui/$(id -u)/com.ferrosadb.ferrosa"
# end::restart-macos[]

# tag::ready-again[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::ready-again[]

# tag::still-there[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
SELECT item, quantity FROM shop.orders WHERE customer = 'ben';
CQL
# end::still-there[]

# tag::stop-linux[]
systemctl --user stop ferrosa.service
# end::stop-linux[]

# tag::stop-macos[]
database=$(launchctl print "gui/$(id -u)/com.ferrosadb.ferrosa" | awk '$1 == "pid" {print $3}')
launchctl bootout "gui/$(id -u)/com.ferrosadb.ferrosa"
caffeinate -w "${database:?the database was not running}"
# end::stop-macos[]

# tag::foreground[]
FERROSA_CONFIG="$HOME/.ferrosa/config/ferrosa.toml" "$HOME/.ferrosa/bin/ferrosa"
# end::foreground[]

# tag::foreground-ready[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::foreground-ready[]

# tag::start-linux[]
systemctl --user start ferrosa.service
# end::start-linux[]

# tag::start-macos[]
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.ferrosadb.ferrosa.plist
# end::start-macos[]

# tag::started[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::started[]
