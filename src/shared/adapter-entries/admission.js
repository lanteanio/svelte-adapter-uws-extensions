import { preload } from '../adapter-sync.js';

await preload('observability');
export const { PRESSURE_REASONS, createAdmissionControl } = await import('../../shared/admission.js');
