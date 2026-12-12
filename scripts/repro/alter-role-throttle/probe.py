"""DT-101 probe. burst: 6 failed ferrosa_user logins first (memory's retries
with the not-yet-applied secret), then ALTER as admin, then log in with the new
password. clean: skip the burst. Prints each outcome."""
import sys, time
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider

port, case = int(sys.argv[1]), sys.argv[2]
NEW = "runtime-pw-dt101"


def login(user, pw):
    c = Cluster(["127.0.0.1"], port=port, protocol_version=4,
                auth_provider=PlainTextAuthProvider(user, pw), connect_timeout=5)
    try:
        s = c.connect()
        s.execute("SELECT release_version FROM system.local")
        return "ok"
    except Exception as e:  # report, do not hide
        return f"FAIL {type(e).__name__}: {str(e)[:160]}"
    finally:
        c.shutdown()


if case == "paced":
    for i, gap in enumerate([0, 1.2, 2.2, 4.2, 8.2]):
        time.sleep(gap)
        print(f"paced attempt {i}: {login('ferrosa_user', NEW)[:60]}")
if case == "burst":
    for i in range(6):
        print(f"pre-ALTER attempt {i}: {login('ferrosa_user', NEW)}")
c = Cluster(["127.0.0.1"], port=port, protocol_version=4,
            auth_provider=PlainTextAuthProvider("ferrosa_admin", "admin-pw-dt101"))
s = c.connect()
s.execute(f"ALTER ROLE ferrosa_user WITH PASSWORD = '{NEW}'")
print("ALTER ok")
c.shutdown()
print("post-ALTER login:", login("ferrosa_user", NEW))
for wait in (8, 60):
    time.sleep(wait)
    print(f"post-ALTER login +{wait}s:", login("ferrosa_user", NEW)[:90])
