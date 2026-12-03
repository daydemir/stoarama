"""Run on Jelly with DATABASE_URL loaded locally; SELECT-only SQL regression checks."""
import importlib.util
from pathlib import Path
spec=importlib.util.spec_from_file_location('cov',Path(__file__).parent/'coverage.py');c=importlib.util.module_from_spec(spec);spec.loader.exec_module(c)
sql=c.query([dict(stream_id=1,tz='America/Los_Angeles')]).replace('WITH ', 'WITH '+(Path(__file__).parent/'coverage_fixture.sql').read_text(),1)
r=c.query_db(sql); a,b=r['streams'];assert a['stream_id']==1 and b['stream_id']==3
assert a['days']=={'2026-11-01':90000};assert a['scheduled']['2026-11-01']==90000
assert b['days']=={'2026-11-01':1800,'2026-11-02':1800};assert set(b['scheduled'].values())=={7200}
print('SQL: DST 25-hour denominator, overlap union, overnight split, purged/retired gaps and account isolation passed')
