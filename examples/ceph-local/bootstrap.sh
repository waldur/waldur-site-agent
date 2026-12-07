#!/bin/bash
# A throwaway single-node Ceph in one container, for trying the ceph_s3 plugin:
# one mon, one mgr, one 10 GiB file-backed BlueStore OSD, RGW on :8000, pools of
# size 1. Not for data you want to keep. Usage: docs/ceph-s3-guide.md, "Try it
# locally".
set -euo pipefail

FSID=${FSID:-$(uuidgen)}
IP=$(hostname -i | awk '{print $1}')
NET=${IP%.*}.0/24
D=/var/lib/ceph

if [ ! -f /etc/ceph/ceph.conf ]; then
  cat > /etc/ceph/ceph.conf <<EOF
[global]
fsid = $FSID
mon_host = $IP
public_network = $NET
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
osd_pool_default_size = 1
osd_pool_default_min_size = 1
mon_allow_pool_size_one = true
mon_warn_on_pool_no_redundancy = false
osd_crush_chooseleaf_type = 0
mon_max_pg_per_osd = 1000

[osd]
osd_objectstore = bluestore
bluestore_block_create = true
bluestore_block_size = 10737418240
osd_memory_target = 939524096

[client.rgw.local]
rgw_frontends = beast port=8000
rgw_enable_usage_log = true
rgw_dns_name = ${RGW_DNS_NAME:-ceph}
EOF

  ceph-authtool --create-keyring /tmp/mon.keyring --gen-key -n mon. --cap mon 'allow *'
  ceph-authtool --create-keyring /etc/ceph/ceph.client.admin.keyring --gen-key -n client.admin \
    --cap mon 'allow *' --cap osd 'allow *' --cap mds 'allow *' --cap mgr 'allow *'
  ceph-authtool /tmp/mon.keyring --import-keyring /etc/ceph/ceph.client.admin.keyring
  monmaptool --create --add mon0 "$IP" --fsid "$FSID" /tmp/monmap
  mkdir -p $D/mon/ceph-mon0 && chown -R ceph:ceph $D /etc/ceph /tmp/mon.keyring /tmp/monmap
  sudo_ceph() { setpriv --reuid=ceph --regid=ceph --init-groups "$@"; }
  sudo_ceph ceph-mon --mkfs -i mon0 --monmap /tmp/monmap --keyring /tmp/mon.keyring
fi
sudo_ceph() { setpriv --reuid=ceph --regid=ceph --init-groups "$@"; }

chown -R ceph:ceph $D
sudo_ceph ceph-mon -i mon0
for _ in $(seq 1 30); do ceph -s >/dev/null 2>&1 && break; sleep 1; done

# mgr
mkdir -p $D/mgr/ceph-mgr0
if [ ! -f $D/mgr/ceph-mgr0/keyring ]; then
  ceph auth get-or-create mgr.mgr0 mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
    -o $D/mgr/ceph-mgr0/keyring
fi
chown -R ceph:ceph $D/mgr
sudo_ceph ceph-mgr -i mgr0

# osd
if [ ! -d $D/osd/ceph-0 ]; then
  OSD_UUID=$(uuidgen)
  OSD_ID=$(ceph osd new "$OSD_UUID")
  mkdir -p "$D/osd/ceph-$OSD_ID"
  ceph auth get-or-create "osd.$OSD_ID" mon 'allow profile osd' mgr 'allow profile osd' osd 'allow *' \
    -o "$D/osd/ceph-$OSD_ID/keyring"
  chown -R ceph:ceph $D/osd
  sudo_ceph ceph-osd -i "$OSD_ID" --mkfs --osd-uuid "$OSD_UUID"
  ceph osd crush add-bucket local host
  ceph osd crush move local root=default
  ceph osd crush add "osd.$OSD_ID" 1.0 host=local
fi
sudo_ceph ceph-osd -i 0

# rgw
mkdir -p $D/radosgw/ceph-rgw.local
if [ ! -f $D/radosgw/ceph-rgw.local/keyring ]; then
  ceph auth get-or-create client.rgw.local mon 'allow rw' osd 'allow rwx' mgr 'allow rw' \
    -o $D/radosgw/ceph-rgw.local/keyring
fi
chown -R ceph:ceph $D/radosgw
sudo_ceph radosgw -n client.rgw.local -k $D/radosgw/ceph-rgw.local/keyring

for _ in $(seq 1 120); do
  curl -s -o /dev/null http://127.0.0.1:8000/ && break; sleep 1
done
echo "CEPH READY"
ceph -s
# Stay in the foreground while the daemons (which fork) run.
exec tail -F /var/log/ceph/ceph-client.rgw.local.log 2>/dev/null || sleep infinity
