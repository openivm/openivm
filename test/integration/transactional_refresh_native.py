"""Run from the OpenIVM checkout with python3 /path/to/check.py after a release build.
Each scenario uses a fresh in-memory database. Failed refreshes are intentional.
"""

import subprocess
import sys

setup = """
LOAD 'build/release/extension/openivm/openivm.duckdb_extension';
SET openivm_disable_daemon=true;
CREATE TABLE t(i INT);
INSERT INTO t VALUES (1);
CREATE MATERIALIZED VIEW m AS SELECT count(*) n FROM t;
INSERT INTO t VALUES (2);
"""
failures = 0


def check(name, sql, query, expected, error=None):
    global failures
    result = subprocess.run(
        ['build/release/duckdb', '-no-agent', '-unsigned', '-list', '-noheader', ':memory:'],
        input=setup + sql + "\nSELECT 'OBSERVED', " + query + ";\n",
        capture_output=True,
        text=True,
        timeout=30,
    )
    actual = [line for line in result.stdout.splitlines() if line.startswith('OBSERVED|')]
    errors = [line for line in result.stderr.splitlines() if 'Error:' in line]
    ok = actual == ['OBSERVED|' + expected] and (
        (len(errors) == 1 and error in errors[0]) if error else not errors and result.returncode == 0
    )
    print('PASS' if ok else 'FAIL', name, 'expected', expected, 'got', actual, errors)
    failures += int(not ok)


def hook(sql, mode='after', view='m'):
    return (
        "INSERT INTO openivm_refresh_hooks SELECT view_name, '"
        + sql.replace("'", "''")
        + "', '"
        + mode
        + "' FROM openivm_views WHERE view_sql_name='"
        + view
        + "';\n"
    )


refresh = "PRAGMA refresh('m');\n"
check('control: runtime error', hook("SELECT error('stop')") + refresh, 'n FROM m', '1', 'stop')
check(
    'upgrade plus cascade failure',
    """
CREATE MATERIALIZED VIEW p AS SELECT i,count(*) n FROM t WHERE random()<1 GROUP BY i;
CREATE MATERIALIZED VIEW c AS SELECT * FROM p;
UPDATE openivm_views SET classification_version='previous',
 reclassification_query='SELECT i,count(*) n FROM memory.main.t GROUP BY i' WHERE view_sql_name='p';
INSERT INTO t VALUES (3);
"""
    + hook("SELECT error('stop')", view='c')
    + "PRAGMA refresh('p');",
    '(SELECT count(*) FROM p),(SELECT count(*) FROM c)',
    '2|2',
    'stop',
)
ddl = hook('CREATE MATERIALIZED VIEW x AS SELECT sum(i) s FROM t; DROP MATERIALIZED VIEW x', 'before')
for explicit in [True, False]:
    check(
        'nested lifecycle explicit=' + str(explicit),
        ddl + ('BEGIN;' + refresh + 'COMMIT;' if explicit else refresh),
        "count(*) FROM openivm_views WHERE view_sql_name='x'",
        '0',
    )
check(
    'new MV visible to nested refresh',
    hook("CREATE MATERIALIZED VIEW x AS SELECT sum(i) s FROM t; PRAGMA refresh('x')", 'before') + refresh,
    "count(*) FROM openivm_views WHERE view_sql_name='x'",
    '1',
)
check('unresolved after-hook', hook('SELECT * FROM missing') + refresh, 'n FROM m', '1', 'missing')
check(
    'caller temp table',
    'CREATE TEMP TABLE audit(i INT);' + hook('INSERT INTO audit VALUES (1)') + refresh,
    'count(*) FROM audit',
    '1',
)
check(
    'hook session restoration',
    'SET VARIABLE v=1;' + hook("SET VARIABLE v=42; SELECT error('stop')") + refresh,
    "getvariable('v'),n FROM m",
    '1|1',
    'stop',
)
check(
    'rollback forced staging',
    "BEGIN; PRAGMA refresh_cross_system('memory','main','memory','main','m');\nROLLBACK;",
    'n FROM m',
    '1',
)
check(
    'pending delivery',
    """CREATE TABLE audit(i INT);
UPDATE openivm_views SET pending_after_hook=true WHERE view_sql_name='m';
"""
    + hook('INSERT INTO audit VALUES (1)')
    + 'BEGIN;'
    + refresh
    + 'COMMIT;'
    + refresh,
    "(SELECT count(*) FROM audit),pending_after_hook FROM openivm_views WHERE view_sql_name='m'",
    '1|false',
)
sys.exit(bool(failures))
