#!/usr/bin/env python3
"""
Measure resident memory per table for plain and layered tables under statistics=(fast).

Single process: RSS growth while creating and writing one row to n tables. The plain mode is the
reference, a layered table on a leader has an ingest and a stable btree and so two statistics
arrays. A follower only opens the stable btree once it has picked up a checkpoint, which this
script never gives it.

Usage: rss_layered.py BUILD_DIR HOME N plain|leader|follower
"""
import os, shutil, sys
import wiredtiger

def rss_kb():
    for line in open('/proc/self/status'):
        if line.startswith('VmRSS:'):
            return int(line.split()[1])

build, home, n, mode = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
shutil.rmtree(home, ignore_errors=True)
os.makedirs(home)
cfg = 'create,cache_size=1G,statistics=(fast),file_manager=(close_idle_time=0),session_max=50'
prefix = 'table:'
if mode != 'plain':
    ext = os.path.join(build, 'ext/page_log/palite/libwiredtiger_palite.so')
    cfg += ',extensions=["%s"=(config="(verbose=0)")]' % ext
    cfg += ',disaggregated=(role="%s",page_log=palite,lose_all_my_data=true)' % mode
    prefix = 'layered:'
conn = wiredtiger.wiredtiger_open(home, cfg)
s = conn.open_session()
base = rss_kb()
for i in range(n):
    s.create('%st%d' % (prefix, i), 'key_format=S,value_format=S')
    c = s.open_cursor('%st%d' % (prefix, i))
    s.begin_transaction()
    c['k'] = 'v'
    s.commit_transaction('commit_timestamp=%x' % (i + 10) if mode != 'plain' else None)
    c.close()
after = rss_kb()
st = s.open_cursor('statistics:')
print(f'{mode:8s} tables={n} per_table={(after - base) * 1024 / n:,.0f}B '
      f'dhandles={st[wiredtiger.stat.conn.dh_conn_handle_count][2]} '
      f'btree_dhandles={st[wiredtiger.stat.conn.dh_conn_handle_btree_count][2]}')
st.close()
conn.close()
shutil.rmtree(home, ignore_errors=True)
