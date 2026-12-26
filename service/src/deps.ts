import type { Pool } from 'pg';
import type { Model } from './model.ts';
import type { PlanningClient } from './planningClient.ts';

export type Deps = { db: Pool; model: Model; planning: PlanningClient; now: () => Date };
