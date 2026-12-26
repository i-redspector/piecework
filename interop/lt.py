"""Runs libtorrent, the library of qBittorrent and Deluge, for the tests."""
import argparse
import sys
import time

import libtorrent as lt

p = argparse.ArgumentParser()
p.add_argument("source")
p.add_argument("dir")
p.add_argument("--port", type=int)
p.add_argument("--utp", action="store_true", help="no TCP")
p.add_argument("--dht", help="address of a node")
a = p.parse_args()

host, port = a.dht.split(":") if a.dht else (None, 0)
s = lt.session({
    "listen_interfaces": "0.0.0.0:%d" % a.port,
    "enable_dht": bool(a.dht),
    "dht_bootstrap_nodes": a.dht or "",
    "dht_restrict_routing_ips": False,
    "dht_restrict_search_ips": False,
    "enable_lsd": False,
    "enable_upnp": False,
    "enable_natpmp": False,
    "allow_multiple_connections_per_ip": True,
    "enable_incoming_tcp": not a.utp,
    "enable_outgoing_tcp": not a.utp,
    "alert_mask": lt.alert.category_t.error_notification | lt.alert.category_t.peer_notification
    | lt.alert.category_t.status_notification | lt.alert.category_t.tracker_notification,
})
if a.source.startswith("magnet:"):
    t = lt.parse_magnet_uri(a.source)
else:
    t = lt.add_torrent_params()
    t.ti = lt.torrent_info(a.source)
t.save_path = a.dir
t.flags &= ~lt.torrent_flags.auto_managed & ~lt.torrent_flags.paused
s.add_torrent(t)
while True:
    for x in s.pop_alerts():
        print(x, file=sys.stderr, flush=True)
    time.sleep(0.2)
