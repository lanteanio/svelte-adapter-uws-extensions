export function taskClaimPlanErrors(plan, table) {
	const scopeIndex = `idx_${table}_pending_scope`;
	const errors = [];
	let scopeReads = 0;
	const visit = (node) => {
		if (node['Relation Name'] === table && /Scan$/.test(node['Node Type'] ?? '')) {
			const index = node['Node Type'] === 'Bitmap Heap Scan'
				? node.Plans?.find(child => child['Node Type'] === 'Bitmap Index Scan')?.['Index Name']
				: node['Index Name'];
			const candidate = node.Alias === 'p' || /^p_\d+$/.test(node.Alias ?? '');
			if (candidate) {
				if (index === scopeIndex) scopeReads++;
				else errors.push(`unexpected candidate ${node['Node Type']} using ${index ?? 'no index'} on ${table}`);
				const recheck = node['Recheck Cond'];
				if (recheck && !/^\(?\s*status\s*=\s*'pending'(?:::[a-z_]+)?\s*\)?$/.test(recheck)) {
					errors.push(`candidate ${node['Node Type']} on ${table} rechecked ${recheck}`);
				}
				const rechecked = node['Rows Removed by Index Recheck'] ?? 0;
				if (rechecked > 0) errors.push(`candidate ${node['Node Type']} on ${table} had ${rechecked} rows removed by index recheck`);
			}
			const removed = node['Rows Removed by Filter'] ?? 0;
			if (removed > 0) errors.push(`${node['Node Type']} on ${table} had ${removed} rows removed by filter`);
		}
		for (const child of node.Plans ?? []) visit(child);
	};
	visit(plan);
	if (scopeReads === 0) errors.push(`missing ${scopeIndex} read`);
	return errors;
}
