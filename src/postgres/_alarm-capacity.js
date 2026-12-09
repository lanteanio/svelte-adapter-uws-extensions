import { topicTenantScopeSql } from '../shared/tenant-topic.js';

// Preserve a durable bucket watermark whenever a settled topic is retired.
// A near-exhausted topic keeps its own row so it cannot exhaust other topics.
export const COMPACT_ALARM_BELOW = '4611686018427387904';
export const alarmBucketSql = topic => `get_byte(decode(md5(${topic}), 'hex'), 0)`;

export function compactAlarmHistory(table) {
	const authority = table + '_generations', floors = table + '_floors';
	return `WITH retired AS (DELETE FROM ${authority} g WHERE reserved = committed AND reserved < ${COMPACT_ALARM_BELOW}
		AND NOT EXISTS (SELECT 1 FROM ${table} a WHERE a.topic = g.topic)
		AND NOT EXISTS (SELECT 1 FROM ${table}_executions e WHERE e.topic = g.topic AND e.generation = g.reserved)
		RETURNING topic, reserved)
		INSERT INTO ${floors} AS f (bucket, watermark)
		SELECT ${alarmBucketSql('topic')}, max(reserved) FROM retired GROUP BY 1
		ON CONFLICT (bucket) DO UPDATE SET watermark = greatest(f.watermark, EXCLUDED.watermark)`;
}

// Shard each tenant's accounting rows so unrelated claims do not share one
// writer lock. The cap probe reads at most 32 rows from the primary key.
export function alarmCapacitySchema(table) {
	const executions = table + '_executions', name = table + '_counts', fn = table + '_count_sync';
	const target = `@S@."${name}"`;
	const scope = topicTenantScopeSql('topic');
	const shard = "get_byte(decode(md5(topic), 'hex'), 0) % 32";
	const group = (rows, sign) => `SELECT ${scope} AS scope, ${shard} AS shard, ${sign}count(*) AS n FROM ${rows} GROUP BY 1, 2`;
	const insert = group('added', ''), remove = group('removed', '-');
	const changes = `SELECT scope, shard, sum(n)::bigint AS n FROM (${insert} UNION ALL ${remove}) changes GROUP BY 1,2 HAVING sum(n) <> 0`;
	const apply = query => `FOR d IN ${query} ORDER BY 1,2 LOOP INSERT INTO ${target} AS c (scope, shard, records) VALUES (d.scope, d.shard, d.n) ON CONFLICT (scope, shard) DO UPDATE SET records = c.records + EXCLUDED.records; IF d.n < 0 THEN DELETE FROM ${target} WHERE scope = d.scope AND shard = d.shard AND records = 0; END IF; END LOOP;`;
	const source = [
		' DECLARE d record; BEGIN',
		`IF TG_OP = 'INSERT' THEN ${apply(insert)}`,
		`ELSIF TG_OP = 'DELETE' THEN ${apply(remove)}`,
		`ELSIF TG_OP = 'UPDATE' THEN ${apply(changes)}`,
		`ELSE DELETE FROM ${target}; END IF; RETURN NULL; END `
	].join(' ');
	const triggers = [['INSERT', 4, null, 'added'], ['UPDATE', 16, 'removed', 'added'], ['DELETE', 8, 'removed', null], ['TRUNCATE', 32, null, null]]
		.map(([event, type, oldTable, newTable]) => ({ name: table + '_count_' + event.toLowerCase(), event, type, oldTable, newTable, function: fn, config: 'search_path=pg_catalog, pg_temp', source }));
	const install = triggers.map(entry => {
		const refs = [entry.oldTable && 'OLD TABLE AS removed', entry.newTable && 'NEW TABLE AS added'].filter(Boolean).join(' ');
		return `EXECUTE format('CREATE OR REPLACE TRIGGER %I AFTER ${entry.event} ON %s.%I ${refs ? 'REFERENCING ' + refs + ' ' : ''}FOR EACH STATEMENT EXECUTE FUNCTION %s.%I()', '${entry.name}', target, '${executions}', target, '${fn}');`;
	});
	return {
		triggers,
		relation: { name, columns: [['scope','text',true], ['shard','integer',true], ['records','bigint',true]], primary: ['scope','shard'], indexes: [], checks: [], privileges: ['SELECT','INSERT','UPDATE','DELETE'] },
		statements: [
			`CREATE TABLE IF NOT EXISTS ${name} (scope text NOT NULL, shard integer NOT NULL, records bigint NOT NULL, PRIMARY KEY (scope, shard))`,
			`DO $migration$ DECLARE target text; BEGIN LOCK TABLE ${executions} IN SHARE ROW EXCLUSIVE MODE;`
				+ ` SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='${executions}'::regclass;`
				+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${fn}', replace($sync$${source}$sync$, '@S@', target));`
				+ ` ${install.join(' ')} DELETE FROM ${name}; INSERT INTO ${name} (scope,shard,records) ${group(executions, '')}; END $migration$`
		]
	};
}
