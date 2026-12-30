#!/usr/bin/env bash
# Every command shown in operate.adoc, in page order.
# scripts/docs/README.md describes the format.

# tag::terminal[]
export PATH="$HOME/.ferrosa/bin:$PATH"
source ~/ferrosa-clients/bin/activate
# end::terminal[]

# tag::version[]
ferrosa --version
# end::version[]

# tag::upgrade[]
curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --service --no-password
# end::upgrade[]

# tag::stop-linux[]
systemctl --user stop ferrosa.service
# end::stop-linux[]

# tag::stop-macos[]
database=$(launchctl print "gui/$(id -u)/com.ferrosadb.ferrosa" | awk '$1 == "pid" {print $3}')
launchctl bootout "gui/$(id -u)/com.ferrosadb.ferrosa"
caffeinate -w "${database:?the database was not running}"
# end::stop-macos[]

# tag::backup[]
(umask 077 && tar -czf ~/ferrosa-backup.tar.gz -C ~/.ferrosa config/ferrosa.toml data)
tar -tzf ~/ferrosa-backup.tar.gz > /dev/null && echo "the backup is complete"
# end::backup[]

# tag::start-linux[]
systemctl --user start ferrosa.service
# end::start-linux[]

# tag::start-macos[]
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.ferrosadb.ferrosa.plist
# end::start-macos[]

# tag::ready[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::ready[]

# tag::lose[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
DROP TABLE shop.orders;
CQL
# end::lose[]

# tag::restore-stop-linux[]
systemctl --user stop ferrosa.service
# end::restore-stop-linux[]

# tag::restore-stop-macos[]
database=$(launchctl print "gui/$(id -u)/com.ferrosadb.ferrosa" | awk '$1 == "pid" {print $3}')
launchctl bootout "gui/$(id -u)/com.ferrosadb.ferrosa"
caffeinate -w "${database:?the database was not running}"
# end::restore-stop-macos[]

# tag::restore[]
mv ~/.ferrosa/data ~/.ferrosa/data.old
tar -xzf ~/ferrosa-backup.tar.gz -C ~/.ferrosa
# end::restore[]

# tag::restore-start-linux[]
systemctl --user start ferrosa.service
# end::restore-start-linux[]

# tag::restore-start-macos[]
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.ferrosadb.ferrosa.plist
# end::restore-start-macos[]

# tag::restore-ready[]
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
# end::restore-ready[]

# tag::restore-check[]
cqlsh -u ferrosa_admin -p ferrosa_admin 127.0.0.1 <<'CQL'
SELECT item, quantity FROM shop.orders WHERE customer = 'ana';
CQL
# end::restore-check[]

# tag::restore-clean[]
rm -r ~/.ferrosa/data.old
# end::restore-clean[]

# tag::log[]
tail -n 20 ~/.ferrosa/logs/ferrosa.out.log
# end::log[]

# tag::service-linux[]
systemctl --user --no-pager status ferrosa.service
# end::service-linux[]

# tag::service-macos[]
launchctl print "gui/$(id -u)/com.ferrosadb.ferrosa" | head -n 20
# end::service-macos[]

# tag::password-user[]
ferrosa-ctl auth set-password --force --user ferrosa_user
# end::password-user[]

# tag::password-graph[]
ferrosa-ctl auth set-password --force --user graph_engine
# end::password-graph[]

# tag::password-admin[]
ferrosa-ctl auth set-password --force --user ferrosa_admin
# end::password-admin[]

# tag::password-check[]
ferrosa-ctl --username ferrosa_admin status
# end::password-check[]

# tag::uninstall-linux[]
systemctl --user disable --now ferrosa.service
rm ~/.config/systemd/user/ferrosa.service
systemctl --user daemon-reload
# end::uninstall-linux[]

# tag::uninstall-macos[]
database=$(launchctl print "gui/$(id -u)/com.ferrosadb.ferrosa" | awk '$1 == "pid" {print $3}')
launchctl bootout "gui/$(id -u)/com.ferrosadb.ferrosa"
caffeinate -w "${database:?the database was not running}"
rm ~/Library/LaunchAgents/com.ferrosadb.ferrosa.plist
# end::uninstall-macos[]

# tag::uninstall-programs[]
rm ~/.ferrosa/bin/ferrosa ~/.ferrosa/bin/ferrosa-ctl
# end::uninstall-programs[]

# tag::uninstall-data[]
rm -r ~/.ferrosa/data ~/.ferrosa/logs
rm ~/.ferrosa/config/ferrosa.toml
# end::uninstall-data[]
