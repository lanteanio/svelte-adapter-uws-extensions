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

export function taskCapacitySchema(table, deferClaims = false, deferDeletes = false) {
	const name = table + '_pending', fn = table + '_pending_sync';
	const target = `@S@."${name}"`;
	// Every batch locks the global row first and retains it even at zero.
	// An unrelated heartbeat or terminal-row cleanup touches no counters.
	// A claim may keep its task-row locks while a second dispatcher skips them.
	// Its debits belong to the transaction until commit, so it never pins a
	// shared quota row while application code is holding that transaction.
	const stage = [
		`FOR d IN ${pendingCounts('removed')} LOOP INSERT INTO ${target} AS c (scope,records,input_bytes)`,
		`VALUES (pg_current_xact_id()::text || '/' || d.scope,d.n,d.bytes) ON CONFLICT (scope) DO UPDATE SET records=c.records+EXCLUDED.records, input_bytes=c.input_bytes+EXCLUDED.input_bytes;`,
		'END LOOP; RETURN NULL;'
	];
	const source = [
		' DECLARE d record; BEGIN',
		`IF TG_OP = 'TRUNCATE' THEN DELETE FROM ${target} WHERE scope <> 'g'; UPDATE ${target} SET records=0, input_bytes=0 WHERE scope='g'; RETURN NULL; END IF;`,
		...(deferClaims ? [
			"IF TG_OP = 'UPDATE' THEN IF NOT EXISTS (SELECT 1 FROM added WHERE status='pending') THEN",
			...stage, 'END IF; END IF;'
		] : []),
		// Erasure also has a round trip before COMMIT. Keep its debits private
		// until then, so an unrelated producer can update the global count.
		...(deferDeletes ? ["IF TG_OP = 'DELETE' THEN", ...stage, 'END IF;'] : []),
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
	// Replacing only the function needs no table lock, so running producers
	// can neither wait for the migration nor deadlock with it.
	const replaceSync = `DO $migration$ DECLARE target text; BEGIN`
		+ ` SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='${table}'::regclass;`
		+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${fn}', replace($sync$${source}$sync$, '@S@', target)); END $migration$`;
	return {
		triggers, releaseTrigger, upgrade, replaceSync,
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

const admissionParams = [
	'p_scope text', 'p_id uuid', 'p_input text', 'p_version integer', 'p_tenant text', 'p_user text',
	'p_ttl bigint', 'p_name text', 'p_key text', 'p_request text', 'p_parent text', 'p_state text',
	'p_stored text', 'p_bytes bigint', 'p_identity text', 'p_global_limit bigint', 'p_tenant_limit bigint', 'p_user_limit bigint', 'p_byte_limit bigint'
];
export const admissionTypes = admissionParams.map(param => param.split(' ')[1]);

// The lock and the counter read must be different commands at READ COMMITTED.
// VOLATILE takes a fresh snapshot after each wait, including the first insert
// for an identity with no count row yet.
// The function has no search_path of its own. Its inserts run the triggers and
// row policies of the application, which look up their tables on the path of
// the caller. A receipt and its task are one statement, so that an AFTER trigger
// on either table sees both rows. A repeat tries that insert before it reads the
// receipt, because a trigger or policy may refuse the call.
export function taskAdmission(table) {
	const name = table + '_admit';
	const row = `@S@."${table}"`, pending = `@S@."${table}_pending"`, receipts = `@S@."${table}_receipts"`;
	const scope = capacityScopes('p_version', 'p_tenant', 'p_user');
	const columns = `svti_tasks_id, name, input, svti_idempotency_key, request_id, user_id, traceparent, tracestate,
    status, fence, fence_expires_at, attempts, identity_version, tenant_id, pending_input_bytes`;
	const values = `p_name, payload, p_key, p_request, p_user, p_parent, p_state,
    'pending', gen_random_uuid(), now(), 0, p_version, p_tenant, p_bytes`;
	const body = `DECLARE
  relation oid;
  now_ms bigint;
  payload jsonb;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    refused := 'isolation';
    RETURN NEXT;
    RETURN;
  END IF;
  payload := coalesce(p_stored, p_input)::jsonb;
  SELECT typrelid INTO relation FROM pg_catalog.pg_type WHERE oid = pg_typeof(NULL::${row});
  IF p_version = 1 AND p_user IS NOT NULL THEN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(relation::text || ':' || p_identity, 0));
  END IF;
  PERFORM pg_advisory_xact_lock(hashtextextended('svti:tasks:pending:' || relation::text, 0));

  SELECT CASE WHEN g.scope IS NULL THEN 'missing'
    WHEN g.records >= p_global_limit THEN 'maxPending'
    WHEN t.records >= p_tenant_limit THEN 'maxPendingPerTenant'
    WHEN u.records >= p_user_limit THEN 'maxPendingPerUser'
    WHEN g.input_bytes > p_byte_limit - p_bytes THEN 'maxPendingBytes'
    END INTO refused FROM (SELECT 1) anchor
    LEFT JOIN ${pending} g ON g.scope='g'
    LEFT JOIN ${pending} t ON t.scope=${scope.tenant}
    LEFT JOIN ${pending} u ON u.scope=${scope.user};

  IF p_scope IS NOT NULL THEN
    now_ms := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    IF refused IS NULL THEN
      RETURN QUERY WITH receipt AS (
        INSERT INTO ${receipts} AS r (scope, svti_tasks_id, input, identity_version, tenant_id, user_id, created_at, dedup_expires_at)
        VALUES (p_scope, p_id, p_input, p_version, p_tenant, p_user, now_ms, now_ms + p_ttl)
        ON CONFLICT (scope) DO UPDATE SET svti_tasks_id = EXCLUDED.svti_tasks_id, input = EXCLUDED.input,
          identity_version = EXCLUDED.identity_version, tenant_id = EXCLUDED.tenant_id, user_id = EXCLUDED.user_id,
          created_at = EXCLUDED.created_at, dedup_expires_at = EXCLUDED.dedup_expires_at
        WHERE r.dedup_expires_at <= EXCLUDED.created_at
        RETURNING r.svti_tasks_id, r.dedup_expires_at
      ), task AS (
        INSERT INTO ${row} (${columns})
        SELECT receipt.svti_tasks_id, ${values} FROM receipt
      )
      SELECT receipt.svti_tasks_id, receipt.dedup_expires_at::text, NULL::text, NULL::boolean FROM receipt;
      IF FOUND THEN RETURN; END IF;
    END IF;
    IF refused IS DISTINCT FROM 'missing' THEN
      SELECT r.svti_tasks_id, r.dedup_expires_at::text,
             r.input COLLATE "C" = p_input AND r.identity_version IS NOT DISTINCT FROM p_version
             AND r.tenant_id COLLATE "C" IS NOT DISTINCT FROM p_tenant
             AND r.user_id COLLATE "C" IS NOT DISTINCT FROM p_user
        INTO id, expires, matched FROM ${receipts} r
       WHERE r.scope = p_scope AND r.dedup_expires_at > now_ms;
      IF FOUND THEN
        refused := NULL;
        RETURN NEXT;
        RETURN;
      END IF;
    END IF;
  END IF;
  IF refused IS NOT NULL THEN
    RETURN NEXT;
  ELSIF p_scope IS NULL THEN
    INSERT INTO ${row} (${columns}) VALUES (p_id, ${values});
    id := p_id;
    RETURN NEXT;
  END IF;
END`.replace(/\s+/g, ' ');
	const statement = `DO $migration$ DECLARE target text; BEGIN
		SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target
		  FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='${table}'::regclass;
		EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I(${admissionParams.join(', ')})
			RETURNS TABLE(id uuid, expires text, refused text, matched boolean)
			LANGUAGE plpgsql VOLATILE AS %L',
			target, '${name}', replace($admit$${body}$admit$, '@S@', target));
	END $migration$`.replace(/\s+/g, ' ');
	return { name, body, arguments: admissionParams.map(param => param.split(' ')[0]), signature: name + '(' + admissionTypes.join(',') + ')', statement };
}
