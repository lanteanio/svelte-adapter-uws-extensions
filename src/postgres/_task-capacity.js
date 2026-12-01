export const DEFAULT_TASK_CAPACITY = Object.freeze({
	maxPending: 100000,
	maxPendingPerTenant: Infinity,
	maxPendingPerUser: Infinity,
	maxPendingBytes: 268435456
});

// Scope keys are derived in PostgreSQL for both admission and accounting.
// A digest bounds index entries and keeps tenant and principal names out of
// the accounting relation. The unstamped scope is distinct from a stamped
// null (untenanted) identity.
export function capacityScopes(version, tenant, user) {
	const digest = fields => `encode(sha256(convert_to(jsonb_build_array(${fields})::text, 'UTF8')), 'hex')`;
	return {
		tenant: `CASE WHEN ${version} = 1 THEN 't:' || ${digest(tenant)} ELSE 't' END`,
		user: `CASE WHEN ${version} = 1 AND ${user} IS NOT NULL THEN 'u:' || ${digest(tenant + ', ' + user)} END`
	};
}

export function pendingCounts(relation) {
	const scope = capacityScopes('p.identity_version', 'p.tenant_id', 'p.user_id');
	return `SELECT s.scope, count(*)::bigint AS n, sum(CASE WHEN s.scope='g' THEN coalesce(p.pending_input_bytes, octet_length(convert_to(coalesce(p.input::text, 'null'), 'UTF8'))) ELSE 0 END)::bigint AS bytes`
		+ ` FROM ${relation} p CROSS JOIN LATERAL (VALUES ('g'), (${scope.tenant}), (${scope.user})) s(scope)`
		+ " WHERE p.status='pending' AND s.scope IS NOT NULL GROUP BY s.scope ORDER BY (s.scope <> 'g'), s.scope";
}

export function taskCapacitySchema(table, deferClaims = false) {
	const name = table + '_pending', fn = table + '_pending_sync';
	const target = `@S@."${name}"`;
	// Every batch locks the global row first and retains it even at zero.
	// An unrelated heartbeat or terminal-row cleanup touches no counters.
	// A claim may keep its task-row locks while a second dispatcher skips them.
	// Its debits belong to the transaction until commit, so it never pins a
	// shared quota row while application code is holding that transaction.
	const stagedDebits = [
		`IF TG_OP = 'UPDATE' THEN IF NOT EXISTS (SELECT 1 FROM added WHERE status='pending') THEN`,
		`FOR d IN ${pendingCounts('removed')} LOOP INSERT INTO ${target} AS c (scope,records,input_bytes)`,
		`VALUES (pg_current_xact_id()::text || '/' || d.scope,d.n,d.bytes) ON CONFLICT (scope) DO UPDATE SET records=c.records+EXCLUDED.records, input_bytes=c.input_bytes+EXCLUDED.input_bytes;`,
		'END LOOP; RETURN NULL; END IF; END IF;'
	];
	const source = [
		' DECLARE d record; BEGIN',
		`IF TG_OP = 'TRUNCATE' THEN DELETE FROM ${target} WHERE scope <> 'g'; UPDATE ${target} SET records=0, input_bytes=0 WHERE scope='g'; RETURN NULL; END IF;`,
		...(deferClaims ? stagedDebits : []),
		`IF TG_OP <> 'INSERT' THEN FOR d IN ${pendingCounts('removed')} LOOP`,
		`UPDATE ${target} SET records=records-d.n, input_bytes=input_bytes-d.bytes WHERE scope=d.scope;`,
		`IF d.scope <> 'g' THEN DELETE FROM ${target} WHERE scope=d.scope AND records=0; END IF; END LOOP; END IF;`,
		`IF TG_OP <> 'DELETE' THEN FOR d IN ${pendingCounts('added')} LOOP`,
		`INSERT INTO ${target} AS c (scope,records,input_bytes) VALUES (d.scope,d.n,d.bytes) ON CONFLICT (scope) DO UPDATE SET records=c.records+EXCLUDED.records, input_bytes=c.input_bytes+EXCLUDED.input_bytes;`,
		'END LOOP; END IF; RETURN NULL; END '
	].join(' ');
	const config = 'search_path=pg_catalog, pg_temp';
	const triggers = [['INSERT', 4, null, 'added'], ['UPDATE', 16, 'removed', 'added'], ['DELETE', 8, 'removed', null], ['TRUNCATE', 32, null, null]]
		.map(([event, type, oldTable, newTable]) => ({ name: table + '_pending_' + event.toLowerCase(), event, type, oldTable, newTable, function: fn, config, source }));
	const install = triggers.map(entry => {
		const refs = [entry.oldTable && 'OLD TABLE AS removed', entry.newTable && 'NEW TABLE AS added'].filter(Boolean).join(' ');
		return `EXECUTE format('CREATE OR REPLACE TRIGGER %I AFTER ${entry.event} ON %s.%I ${refs ? 'REFERENCING ' + refs + ' ' : ''}FOR EACH STATEMENT EXECUTE FUNCTION %s.%I()', '${entry.name}', target, '${table}', target, '${fn}');`;
	});
	const releaseName = table + '_pending_release';
	const debitSource = [
		` DECLARE real_scope text; delta record; BEGIN real_scope := split_part(NEW.scope, '/', 2); IF real_scope = '' THEN RETURN NULL; END IF;`,
		`DELETE FROM ${target} WHERE scope=NEW.scope RETURNING records,input_bytes INTO delta; IF NOT FOUND THEN RETURN NULL; END IF;`,
		`UPDATE ${target} SET records=records-delta.records, input_bytes=input_bytes-delta.input_bytes WHERE scope=real_scope;`,
		`IF real_scope <> 'g' THEN DELETE FROM ${target} WHERE scope=real_scope AND records=0; END IF; RETURN NULL; END `
	].join(' ');
	const releaseTrigger = { name: releaseName, function: releaseName, type: 5, deferred: true, oldTable: null, newTable: null, config, source: debitSource };
	const upgrade = `DO $migration$ DECLARE target text; BEGIN LOCK TABLE ${table} IN SHARE ROW EXCLUSIVE MODE;`
		+ ` SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='${table}'::regclass;`
		+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${fn}', replace($sync$${source}$sync$, '@S@', target));`
		+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${releaseName}', replace($sync$${debitSource}$sync$, '@S@', target));`
		+ ` EXECUTE format('DROP TRIGGER IF EXISTS %I ON %s.%I', '${releaseName}', target, '${name}');`
		+ ` EXECUTE format('CREATE CONSTRAINT TRIGGER %I AFTER INSERT ON %s.%I DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION %s.%I()', '${releaseName}', target, '${name}', target, '${releaseName}'); END $migration$`;
	return {
		triggers, releaseTrigger, upgrade,
		relation: { name, columns: [['scope','text',true], ['records','bigint',true], ['input_bytes','bigint',true]],
			primary: ['scope'], indexes: [], checks: [], additions: [], privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE'] },
		statements: [
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS pending_input_bytes BIGINT`,
			`CREATE TABLE IF NOT EXISTS ${name} (scope TEXT NOT NULL, records BIGINT NOT NULL, input_bytes BIGINT NOT NULL, PRIMARY KEY (scope))`,
			`DO $migration$ DECLARE target text; BEGIN LOCK TABLE ${table} IN SHARE ROW EXCLUSIVE MODE;`
				+ ` SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='${table}'::regclass;`
				+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${fn}', replace($sync$${source}$sync$, '@S@', target));`
				+ ` ${install.join(' ')} DELETE FROM ${name}; INSERT INTO ${name} (scope,records,input_bytes) ${pendingCounts(table)};`
				+ ` INSERT INTO ${name} (scope,records,input_bytes) VALUES ('g',0,0) ON CONFLICT (scope) DO NOTHING; END $migration$`
		]
	};
}
